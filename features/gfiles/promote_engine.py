#openbot\features\gfiles\promote_engine.py
"""推广转发执行器：清单（media_cache.group_files）→ get_messages 取媒体 → send_file 重发 → 推广插入

关键点（与用户确认过的逻辑）：
- 用 get_messages(chat_id, ids=msg_id) 重新拉完整媒体对象，Telethon 自动带回 access_hash/file_reference，
  无需入库存储 → 目标群禁转也能 send_file 触发（不是 forward）。
- 无媒体/已删除 → skipped（计入进度，不影响其它）。
- 连续发送间隔 3 秒起步（可调）；FloodWait 等待；网络错误复用 download_engine 的断网恢复机制。
- 每 promo_every 条成功插入 1 条推广消息（指定消息转发 / 自定义文案两种模式）。
- v1.5 聚合模式（album=1，默认）：按 grouped_id 把同一媒体组（相册）的多条消息
  用 send_file(album=True) 合成一条相册发送，勾选集合内聚合（没勾的同组消息不发送）；
  相册文字只带组第一条（Telegram 平台限制）；album 失败自动回退逐条单发。
"""
import asyncio
import logging
import mimetypes  # [FIX-20261227-C4] relay 下载缓存按 mime 推扩展名（避免落成 .file 丢播放属性）
import os
import random  # [FIX-20261024-D-19] 补顶部 import random（原函数内重复 import）
import re
import time

from telethon.errors import FloodWaitError, FloodPremiumWaitError

# [v4-20261230] FloodPremiumWaitError 不继承 FloodWaitError，必须两个一起抓，
#   否则限流落到 except Exception 被当成失败 → 下一轮又打一遍（撞墙次数翻倍）
_FLOOD_CATCH = (FloodWaitError, FloodPremiumWaitError)
from core.download_engine import is_network_error as _is_network_error

from core import media_cache
from core.download_engine import is_network_error, on_network_error, wait_for_network
_wait_for_network = wait_for_network
# 统一取消息入口（带全局锁，避免并发读同一连接 → readexactly 撞车）
from core.client_ops import get_messages as _get_messages
from core.client_ops import get_entity as _get_entity
from core.client_ops import send_file as _send_file
from core.client_ops import send_message as _send_message
from core.client_ops import delete_messages as _delete_messages

logger = logging.getLogger(__name__)

TAG_RE = re.compile(r'#[\w\u4e00-\u9fa5]+')

# [FIX-20261227-C8] 单个发送单元（单条/相册）的 RPC 硬超时（秒）。
# 原来整条发送链路没有任何超时：一次 forwardMessages/send_file 请求悬空（连接假死、限流后不回包），
# 整个任务协程就永久挂住——任务行还留在 status=1「执行中」，进度不再更新，只能重启容器才恢复。
# 超时后绝不能简单当"失败"直接重发（可能其实已送达 → 会重复），一律先强制刷新目标群索引核实。
UNIT_RPC_TIMEOUT = int(os.getenv("PROMOTE_RPC_TIMEOUT", "180"))


def _extract_tags(text):
    """提取消息文字中的 #标签，空格连接；无标签返回 ''"""
    if not text:
        return ""
    return " ".join(TAG_RE.findall(text))


CHECK_EVERY = int(os.getenv("PROMOTE_CHECK_EVERY", "1"))

FETCH_BATCH = int(os.getenv("PROMOTE_FETCH_BATCH", "100"))


def _parse_filters(filters):
    """filters 形如 'photo,video' 或 'all'；返回 set 或 None（all）"""
    f = (filters or "all").strip().lower()
    if f in ("", "all"):
        return None
    return {x.strip() for x in f.split(",") if x.strip()}


def _load_source_list(src_chat_id, filters):
    """从共享缓存取来源群文件清单（invalid=0，media_type 匹配 filters，msg_id 倒序）。
    与群文件查询共用一份缓存（用户确认的口径）。"""
    where = "chat_id=? AND invalid=0"
    params = [src_chat_id]
    mt = _parse_filters(filters)
    if mt is not None:
        # [FIX-20261024-D-06] 参数化 IN 查询（原字符串拼 '%s' 有注入面）
        placeholders = ",".join("?" for _ in sorted(mt))
        where += f" AND media_type IN ({placeholders})"
        params.extend(sorted(mt))
    conn = media_cache._conn()
    try:
        rows = conn.execute(
            "SELECT chat_id, msg_id, file_name, media_type, hashtag, grouped_id FROM group_files "
            "WHERE %s ORDER BY msg_id DESC" % where,
            params,
        ).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def _detect_media_type(msg):
    """按 Telegram 媒体类型判断分类（与扫描器口径一致）"""
    if not msg or not msg.media:
        return "text"
    m = msg.media
    import telethon
    if isinstance(m, telethon.tl.types.MessageMediaPhoto):
        return "photo"
    if isinstance(m, telethon.tl.types.MessageMediaDocument):
        d = m.document
        if d and d.mime_type:
            mt = d.mime_type.lower()
            if mt.startswith("video/"):
                return "video"
            if mt.startswith("audio/"):
                return "audio"
        return "document"
    return "document"


async def _iter_cond_media(client, src, filters, limit=20000, offset_id=0, min_id=0, raise_on_error=False, on_progress=None):
    """条件选择拉取：不依赖 media_cache 缓存，直接 iter_messages 按 filters 过滤媒体。
    filters 形如 'all' / 'photo,video,audio,document'；返回 [{'msg_id': int, 'media_type': str}]。
    供执行模式 A(直接开始)/B(先建索引) 使用；C(全量扫描) 走 _load_source_list 缓存。

    [FIX-20261227-C1] 续扫两种方向（原来只能从最新往旧翻固定窗口）：
      offset_id  从该 msg_id 开始往「更旧」的方向扫（不含该条）——接上次扫到的最旧位置继续；
      min_id     只要比该 msg_id「更新」的消息——补上次扫过之后新进收藏的内容。
    [FIX-20261227-C2] raise_on_error=True 时扫描失败直接抛：原来异常只 warning 就返回残缺列表，
    上层把"扫描失败"当成"来源群无匹配媒体"静默结案（任务显示成功、实际一条没扫），
    目标群不可访问时也走这里，会被误判成"没东西可转"。
    [FIX-20261227-S1] on_progress(已发现条数)：扫描阶段每 1000 条回调一次，
    页面不再长时间只显示"准备中"（原来 5~6 分钟黑屏，用户以为卡死）。"""
    mt = _parse_filters(filters)
    items = []
    n_seen = 0
    kw = {}
    if offset_id:
        kw["offset_id"] = int(offset_id)
    if min_id:
        kw["min_id"] = int(min_id)
    try:
        async for m in client.iter_messages(src, limit=limit, **kw):
            n_seen += 1
            if on_progress and n_seen % 1000 == 0:
                try:
                    on_progress(n_seen)
                except Exception:
                    pass
            if not m or not m.media:
                continue
            t = _detect_media_type(m)
            if mt is not None and t not in mt:
                continue
            items.append({"msg_id": m.id, "media_type": t})
    except Exception as e:
        logger.warning("⚠️ 条件选择拉取来源群失败 src=%s offset=%s min=%s: %s", src, offset_id, min_id, e)
        if raise_on_error:
            raise
    return items


async def _run_cond_download(client, src, msg_ids, task_id):
    """条件选择下载动作：拉取的媒体逐条 download_media 到下载目录（仅下载不转发，走 promote_tasks 进度/完成态）。
    [FIX-20261213-PD] 与 #14 同源的三处补齐：
      ① 取消息走 client_ops 带锁入口（原来裸 client.get_messages，与下载/转发并发会 readexactly 撞车）；
      ② 先写 `.temp` 再 os.replace 成最终名，磁盘不足直接跳过（原来直写最终名，中断会留"看起来正常"的半截文件）；
      ③ 每 5 条检查一次任务 status==4，用户点取消能当场停（原来只有全部跑完才收工）。"""
    from features.gfiles import promote_db as pdb
    from core.database import DOWNLOAD_DIR
    import shutil
    total = len(msg_ids)
    ok = skip = fail = 0
    save_root = os.path.join(DOWNLOAD_DIR, str(src))
    os.makedirs(save_root, exist_ok=True)
    margin = 200 * 1024 * 1024
    pdb.update_task_progress(task_id, total=total, result="开始下载 %s 条" % total)
    for i, mid in enumerate(msg_ids, 1):
        cur = pdb.get_task(task_id)
        if cur and cur.get("status") == 4:
            pdb.update_task_progress(task_id, status=4, total=total, success=ok, failed=fail,
                                     skipped=skip, result="已取消：成功 %s 失败 %s 跳过 %s" % (ok, fail, skip))
            return
        tmp = None
        try:
            m = await _get_messages(client, src, ids=mid)
            if not m or not m.media:
                skip += 1
            else:
                size = int(getattr(getattr(m, "file", None), "size", 0) or 0)
                free = shutil.disk_usage(save_root).free
                if size and free < size * 1.2 + margin:
                    fail += 1
                    logger.warning("⚠️ 条件下载跳过（磁盘不足）msg=%s 需要 %s 剩余 %s", mid, size, free)
                else:
                    fname = os.path.basename(getattr(getattr(m, "file", None), "name", "") or "")
                    if not fname:
                        t = _detect_media_type(m)
                        fname = "%s%s" % (mid, ".jpg" if t == "photo" else (".mp4" if t == "video" else ".file"))
                    final = os.path.join(save_root, fname)
                    if os.path.exists(final) and os.path.getsize(final) > 0 and (not size or os.path.getsize(final) >= size):
                        ok += 1   # 已完整存在，不重复下载
                    else:
                        tmp = final + ".temp"
                        path = await client.download_media(m, file=tmp)
                        if path and os.path.exists(path):
                            os.replace(path, final)
                            ok += 1
                            tmp = None
                        else:
                            fail += 1
        except _FLOOD_CATCH as e:
            await asyncio.sleep(min(int(getattr(e, "seconds", 30) or 30), 300))
            fail += 1
        except Exception as e:
            logger.warning("⚠️ 条件选择下载失败 msg=%s: %s", mid, e)
            fail += 1
        finally:
            try:
                if tmp and os.path.exists(tmp):
                    os.remove(tmp)
            except Exception:
                pass
        if i % 5 == 0:
            pdb.update_task_progress(task_id, processed=i, success=ok, failed=fail, skipped=skip,
                                     result="下载进度：%d/%d（成功 %s，跳过 %s，失败 %s）" % (i, total, ok, skip, fail))
    pdb.update_task_progress(task_id, status=2 if fail == 0 else 3, total=total, success=ok,
                             failed=fail, skipped=skip,
                             result="下载完成：成功 %s，跳过 %s，失败 %s" % (ok, skip, fail))


def _match_media_type(event_msg, filters):
    """自动监听时判断新消息是否匹配筛选（photo/video/audio/document）"""
    mt = _parse_filters(filters)
    if mt is None:
        return True
    return _detect_media_type(event_msg) in mt


def _file_names_from_message(m):
    """从消息对象现场提取文件名；无真实文件名的按媒体类型生成占位名（照片=无名.jpg、视频=无名.mp4、音频=无名.音频、其它=无名.文件）"""
    names = []
    try:
        media = getattr(m, "media", None)
        if media is None:
            return names
        mid = getattr(m, "id", None)
        if mid is None:
            mid = "?"
        from telethon.tl.types import MessageMediaPhoto
        # 照片：Telegram 无真实文件名属性，用消息id占位，便于定位
        if isinstance(media, MessageMediaPhoto):
            names.append("消息%s.jpg" % mid)
            return names
        doc = getattr(media, "document", None) or (media if getattr(media, "attributes", None) else None)
        if doc is not None:
            try:
                from telethon.tl.types import DocumentAttributeFilename, DocumentAttributeVideo, DocumentAttributeAudio
            except Exception:
                DocumentAttributeFilename = DocumentAttributeVideo = DocumentAttributeAudio = None
            has_fn = False
            is_video = is_audio = False
            for a in (getattr(doc, "attributes", None) or []):
                if DocumentAttributeFilename is not None and isinstance(a, DocumentAttributeFilename) and getattr(a, "file_name", None):
                    names.append(a.file_name)
                    has_fn = True
                elif DocumentAttributeVideo is not None and isinstance(a, DocumentAttributeVideo):
                    is_video = True
                elif DocumentAttributeAudio is not None and isinstance(a, DocumentAttributeAudio):
                    is_audio = True
            if not has_fn:
                if is_video:
                    names.append("消息%s.mp4" % mid)
                elif is_audio:
                    names.append("消息%s.音频" % mid)
                else:
                    names.append("消息%s.文件" % mid)
            return names
    except Exception:
        pass
    return names


def _clean_filename(f):
    """清洗文件名：去换行/制表/控制字符与零宽字符，去首尾空白；单文件名超长(>100)截断并保留扩展名"""
    if not f:
        return ""
    f = "".join(c for c in f if c >= " " and c != "\u200b")
    f = f.strip()
    if len(f) > 100:
        name, dot, ext = f.rpartition(".")
        keep = 88 if name else 80
        if dot and ext and len(ext) <= 12:
            f = f[:keep] + "…" + dot + ext
        else:
            f = f[:keep] + "…"
    return f


def _get_bot(manager):
    """当前 PTB bot 实例（选 bot 发送时用 Bot API）。参照 gm_manager._get_bot"""
    m = manager
    if m and getattr(m, "bot_app", None) and m.bot_app.bot:
        return m.bot_app.bot
    return None


def _msg_doc_id(m):
    """取消息媒体的文件ID（document.id / photo.id），用于文件ID去重。无媒体返回 None。"""
    try:
        media = getattr(m, "media", None)
        if not media:
            return None
        doc = getattr(media, "document", None)
        if doc is not None:
            return getattr(doc, "id", None)
        # [FIX-20261113] 照片的文件ID在 media.photo.id 上：MessageMediaPhoto 本身没有 id 属性，
        # 原写法 getattr(media, "id") 恒为 None → 图片（含图片相册）从未参与任何去重。
        ph = getattr(media, "photo", None)
        if ph is not None:
            pid = getattr(ph, "id", None)
            if pid is not None:
                return pid
        pid = getattr(media, "id", None)
        if pid is not None:
            return pid
    except Exception:
        pass
    return None


def _msg_meta(m):
    """[FIX-20261115-SF] 取消息的文件名和大小，供跳过/失败明细展示。
    返回 (name, size)；取不到就给空名/0。相册成员各自有自己的文件名。"""
    name, size = "", 0
    if m is None or not hasattr(m, "media"):
        return name, size
    try:
        f = getattr(m, "file", None)
        if f is not None:
            name = getattr(f, "name", None) or ""
            size = int(getattr(f, "size", 0) or 0)
        if not name:
            name = getattr(m, "file_name", None) or ""
        # 消息文本/标题作兜底（纯文字描述或未命名文件时至少能认出是哪条）
        if not name:
            txt = (getattr(m, "text", None) or "").strip().split("\n")[0]
            name = txt[:60]
    except Exception:
        pass
    return name, size


# ===================== 目标群已有文件索引（发送前排除目标群已存在） =====================
_DST_SCAN_LOCKS = {}   # dst_chat_id -> asyncio.Lock（同一目标群串行扫描）


async def ensure_dst_index(client, dst_chat_id, limit=300, stale_sec=600, force=False, incremental=False):
    """扫描目标群最近 limit 条消息，把文件ID写入本地索引（幂等累加）。
    同一目标群串行；默认 stale_sec 内不重复扫。返回 {"indexed": n, "top_msg_id": ...}

    [FIX-20261227-S2] incremental=True 时走增量：索引已有 top_msg_id 且距上次完整核对不足 12 小时，
    只取 top 之后的新消息，抓不到就秒回；不再每次启动都重扫最近 N 条（5000 条要 20 秒，
    页面上一直挂"正在扫描目标群"，看着像卡住）。12 小时后才做一次完整窗口重扫（含已删文件核对）。"""
    import asyncio
    from features.gfiles import promote_db as _pdb
    if not client or not dst_chat_id:
        return {"indexed": 0, "top_msg_id": 0}
    key = int(dst_chat_id)
    lock = _DST_SCAN_LOCKS.get(key)
    if lock is None:
        lock = _DST_SCAN_LOCKS[key] = asyncio.Lock()
    async with lock:
        st = _pdb.get_dst_state(key)
        age = int(time.time()) - int(st.get("updated_ts") or 0)
        if not force and age < stale_sec and _pdb.count_dst_files(key) > 0:
            return st
        _top_prev = int(st.get("top_msg_id") or 0)
        _kw = {}
        _inc = False
        if incremental and not force and _top_prev > 0 \
                and _pdb.count_dst_files(key) > 0 and age < 43200:
            _kw["min_id"] = _top_prev
            _inc = True
        rows, top, lo = [], 0, 0
        try:
            async for m in client.iter_messages(key, limit=int(limit or 300), **_kw):
                mid = getattr(m, "id", 0) or 0
                if mid:
                    top = max(top, mid)
                    lo = mid if not lo else min(lo, mid)
                d = _msg_doc_id(m)
                if d:
                    rows.append((d, getattr(m, "id", 0)))
        except Exception as e:
            logger.warning("⚠️ 扫描目标群失败 dst=%s: %s", dst_chat_id, e)
            return st
        _pdb.index_dst_files(key, rows)
        # [FIX-20261113] 用本次扫描窗口做核对：群里已被删掉的文件，把索引里那行删掉，
        # 下次就不会再因为"记事本上写着有"而永远跳过。窗口外的旧记录不动。
        # [FIX-20261227-S2] 增量模式窗口很窄（top_prev~top），核对无意义，跳过。
        if not _inc:
            try:
                removed = _pdb.reconcile_dst_files(key, lo, top, [d for d, _ in rows])
                if removed:
                    logger.info("🧹 目标群索引核对 dst=%s：清理 %s 条已不存在的记录", dst_chat_id, removed)
            except Exception as e:
                logger.warning("⚠️ 目标群索引核对失败 dst=%s: %s", dst_chat_id, e)
        _top_final = top or _top_prev
        _pdb.set_dst_state(key, _top_final, indexed=_pdb.count_dst_files(key))
        logger.info("📇 目标群索引更新 dst=%s：%s %s 个文件（库内 %s）",
                    dst_chat_id, "新增" if _inc else "本次命中", len(rows), _pdb.count_dst_files(key))
        return {"indexed": _pdb.count_dst_files(key), "top_msg_id": _top_final}


def _unit_doc_ids(u):
    """取一个发送单元（Message / list[Message] / int）里所有文件ID"""
    from features.gfiles import promote_db as _pdb  # noqa: F401  (保持导入一致性)
    try:
        if isinstance(u, list):
            return [d for d in (_msg_doc_id(m) for m in u if m) if d]
        if hasattr(u, "media"):
            d = _msg_doc_id(u)
            return [d] if d else []
    except Exception:
        pass
    return []


def dst_has(u, dst_chat_id):
    """发送单元里是否至少有一个文件已在目标群（同步，直接查库）"""
    from features.gfiles import promote_db as _pdb
    ids = _unit_doc_ids(u)
    return any(_pdb.is_in_dst(dst_chat_id, d) for d in ids)


def filter_dst_dups(u, dst_chat_id):
    """按目标群索引剔除已有文件。返回 (keep, dropped_count)：
    - 单条 Message：已在目标群 → keep=None
    - 相册 list：剔除已有成员，返回剩余（可能为空列表）
    """
    from features.gfiles import promote_db as _pdb
    if isinstance(u, list):
        keep = [m for m in u if not (lambda d: d and _pdb.is_in_dst(dst_chat_id, d))(_msg_doc_id(m))]
        return keep, len(u) - len(keep)
    d = _msg_doc_id(u) if hasattr(u, "media") else None
    if d and _pdb.is_in_dst(dst_chat_id, d):
        return None, 1
    return u, 0


def _dst_msg_id(sm):
    """兼容 telethon(.id) 与 bot PTB(.message_id) 两种消息对象"""
    return getattr(sm, "id", None) or getattr(sm, "message_id", None)


def mark_dst_index(dst_chat_id, u, sent_msgs=None, ok_src=None):
    """发送成功后把该单元的文件登记进"目标群已有"索引（同步写库）。
    [FIX-20261113] 有发送回执时把真实的目标群 msg_id 一起落库（原来固定写 0），
    这样 ensure_dst_index 核对时才知道这条属于哪个消息区间。
    [FIX-20261227-C6] ok_src 非空时只登记这些"确实发成功"的来源消息：
    相册部分失败时，失败成员绝不能进索引，否则以后被当成"目标群已有"永久跳过。"""
    from features.gfiles import promote_db as _pdb
    pairs = []
    try:
        dst_ids = [_dst_msg_id(sm) for sm in (sent_msgs or [])]
        if ok_src is not None:
            members = [m for m in ok_src if m]
            for k, m in enumerate(members):
                d = _msg_doc_id(m)
                if d:
                    pairs.append((d, dst_ids[k] if k < len(dst_ids) else 0))
        elif isinstance(u, list):
            for k, m in enumerate(u):
                d = _msg_doc_id(m)
                if d:
                    pairs.append((d, dst_ids[k] if k < len(dst_ids) else 0))
        elif hasattr(u, "media"):
            d = _msg_doc_id(u)
            if d:
                pairs.append((d, dst_ids[0] if dst_ids else 0))
        else:
            # u 是 int / 没有媒体对象 → 退回按文件ID列表登记（msg_id 记 0）
            pairs = [(d, 0) for d in _unit_doc_ids(u)]
    except Exception as e:
        logger.warning("⚠️ 计算目标群索引登记项失败: %s", e)
    if dst_chat_id and pairs:
        try:
            _pdb.index_dst_files(dst_chat_id, pairs)
        except Exception as e:
            logger.warning("⚠️ 写入目标群索引失败 dst=%s: %s", dst_chat_id, e)


async def _send_via_bot(bot, client, m, dst_chat_id, caption=None):
    """用 Bot API 发送单条媒体：先把 telethon 媒体下载到临时文件，再按媒体类型用 bot 上传。
    返回 (ok, bot_msg)：bot_msg 为 bot 发送后的 PTB Message（.message_id 为目标群消息 id，供撤回）。
    Telethon 媒体对象无法直接传给 Bot API，必须落到文件再上传。"""
    import tempfile
    if bot is None or client is None or m is None:
        return False, None
    media = getattr(m, "media", None)
    if not media:
        return False, None
    ext = ""
    try:
        fn = getattr(getattr(m, "file", None), "name", None)
        ext = os.path.splitext(fn or "")[1]
    except Exception:
        pass
    try:
        from telethon.tl.types import MessageMediaPhoto, MessageMediaDocument
        is_photo = isinstance(media, MessageMediaPhoto)
    except Exception:
        is_photo = False
    fd, tmp = tempfile.mkstemp(suffix=ext or (".jpg" if is_photo else ".file"))
    os.close(fd)
    try:
        path = await client.download_media(m, file=tmp)
        if not path or not os.path.exists(path):
            return False, None
        with open(path, "rb") as f:
            if is_photo:
                sent = await bot.send_photo(dst_chat_id, photo=f, caption=caption)
            else:
                sent = await bot.send_document(dst_chat_id, document=f, caption=caption)
        return True, sent
    except Exception as e:
        logger.warning("⚠️ bot 发送失败 dst=%s msg=%s: %s", dst_chat_id, getattr(m, "id", None), e)
        return False, None
    finally:
        try:
            if os.path.exists(tmp):
                os.remove(tmp)
        except Exception:
            pass


def _build_caption(m, caption_mode, custom_text, with_tag=False, with_filename=False, msg_ids=None, msgs=None):
    """附带文字四模式：0=不带 1=保留原文(含#标签原样) 2=自定义 3=原样+追加
    with_tag=True 时：0 → 只发提取的#标签；1 → 原文（标签已在原文）；2 → 标签+自定义；3 → 原文+自定义
    with_filename=True 时：自动在caption最后追加所有发送文件的文件名列表"""
    original = ""
    if m is not None and getattr(m, "message", None):
        original = m.message or ""
    caption_mode = int(caption_mode or 0)
    custom_text = (custom_text or "").strip()
    tags = _extract_tags(original) if with_tag else ""
    caption = None
    if caption_mode == 0:
        caption = tags or None
    elif caption_mode == 1:
        caption = original or None
    elif caption_mode == 2:
        if tags and custom_text:
            caption = "%s %s" % (tags, custom_text)
        else:
            caption = (tags or custom_text) or None
    elif caption_mode == 3:
        if original and custom_text:
            caption = "%s\n%s" % (original, custom_text)
        else:
            caption = (original or custom_text) or None
    # 附带文件列表：优先从消息对象现场取文件名（新消息无需预扫描）；取不到再查 media_cache 兜底
    if with_filename:
        fnames = []
        if msgs:
            for mm in msgs:
                fnames.extend(_file_names_from_message(mm))
        else:
            fnames = _file_names_from_message(m)
            if not fnames and msg_ids:
                try:
                    from core import media_cache
                    conn = media_cache._conn()
                    try:
                        for mid in msg_ids:
                            row = conn.execute("SELECT file_name FROM group_files WHERE msg_id=? AND invalid=0 LIMIT 1", (int(mid),)).fetchone()
                            if row and row[0]:
                                fnames.append(row[0])
                    finally:
                        conn.close()
                except Exception as e:
                    logger.warning("查询文件名失败：%s", e)
        fnames = [_clean_filename(f) for f in fnames if f]
        if fnames:
            # 超长优先保头部(标签/原文/自定义)，文件列表从尾部按条裁剪，被裁的显示省略数量
            head = (caption or "")
            if len(head) > 620:
                head = head[:600] + "…[原文过长已截断]"
            prefix = "📄 文件列表："
            budget = 1024 - len(head) - 2 - len(prefix) - 14  # head + \n + prefix + \n + 省略预留
            if budget < 0:
                budget = 0
            chosen = []
            used = 0
            cut = 0
            for it in ("• " + f for f in fnames):
                add = len(it) + (1 if chosen else 0)  # 条目间换行
                if used + add > budget:
                    cut += 1
                else:
                    chosen.append(it)
                    used += add
            tail = ("\n…等%d个文件" % cut) if cut else ""
            file_list = prefix + "\n" + "\n".join(chosen) + tail
            if head:
                caption = head + "\n" + file_list
            else:
                caption = file_list
    # caption 超长最终兜底：Telegram 媒体 caption 上限 1024 字符，超了发送会报错。
    try:
        if caption and len(caption) > 1024:
            caption = caption[:1010] + "\n…[内容过长已截断]"
    except Exception:
        pass
    return caption
    # [FIX-20261024-D-11] 已删除不可达的 return None


async def _send_once(client, src_chat_id, msg_id, dst_chat_id, caption=None):
    """单条重发：get_messages 重新拉完整媒体（自动带 access_hash）→ send_file。
    返回 'success' / 'skipped' / 'failed'；网络错误抛出由上层处理。"""
    try:
        m = await _get_messages(client, src_chat_id, ids=msg_id)
        if not m or not m.media:
            return "skipped"
        # 诊断：发送前解析目标群 peer，确认类型/可访问性
        try:
            dst = await client.get_input_entity(dst_chat_id)
            logger.info("🔎 目标群 peer 解析成功 dst=%s -> %s", dst_chat_id, type(dst).__name__)
        except Exception as pe:
            logger.error("❌ 目标群 peer 解析失败 dst=%s: %s", dst_chat_id, pe)
            dst = dst_chat_id
        await _send_file(client, dst, m.media, caption=caption or None)
        return "success"
    except _FLOOD_CATCH as e:
        logger.warning("⏳ FloodWait %s 秒，等待后继续", e.seconds)
        await asyncio.sleep(min(int(getattr(e, "seconds", 30) or 30), 300))
        return "failed"
    except Exception as e:
        if _is_network_error(e):
            raise
        logger.error("❌ 重发失败 msg=%s: %s", msg_id, e)
        return "failed"


# [FIX-20261227-C4] relay 下载缓存：按媒体唯一ID 复用已下载文件，避免重复下载同一文件
_RELAY_CACHE_MAX_BYTES = 20 * 1024 * 1024 * 1024   # 缓存总量上限 20GB，超了按最旧优先清理


def _relay_cache_root():
    from core.database import DOWNLOAD_DIR
    root = os.path.join(DOWNLOAD_DIR, "relay_cache")
    os.makedirs(root, exist_ok=True)
    return root


def _media_cache_key(msg):
    """媒体唯一键：优先文档ID（转发保 ID，同文件重发 ID 不变），其次图片ID，最后消息ID。"""
    m = getattr(msg, "media", None)
    try:
        doc = getattr(m, "document", None)
        if doc is not None and getattr(doc, "id", None):
            return "d%s" % doc.id
        ph = getattr(m, "photo", None)
        if ph is not None and getattr(ph, "id", None):
            return "p%s" % ph.id
    except Exception:
        pass
    return "m%s" % (getattr(msg, "id", 0) or 0)


def _relay_cache_gc(keep=None):
    """缓存超上限时按修改时间从旧到新删（跳过 keep 指定的当前目标文件）。"""
    try:
        root = _relay_cache_root()
        rows = []
        total = 0
        for fn in os.listdir(root):
            p = os.path.join(root, fn)
            try:
                st = os.stat(p)
            except Exception:
                continue
            if not os.path.isfile(p):
                continue
            rows.append((st.st_mtime, st.st_size, p))
            total += st.st_size
        if total <= _RELAY_CACHE_MAX_BYTES:
            return
        rows.sort(key=lambda x: x[0])
        for _, sz, p in rows:
            if total <= _RELAY_CACHE_MAX_BYTES:
                break
            if keep and os.path.abspath(p) == os.path.abspath(keep):
                continue
            try:
                os.remove(p)
                total -= sz
                logger.info("🧹 relay 缓存清理 %s（%s 字节）", os.path.basename(p), sz)
            except Exception:
                pass
    except Exception as e:
        logger.warning("⚠️ relay 缓存清理失败: %s", e)


async def _send_media_relay(client, dst_chat_id, msg, caption=None, relay=False):
    """发送单条媒体：relay=False 直接引用发送（现状）；relay=True 时若引用发送失败（常见于来源群禁止转发/保护），
    自动降级为 下载到固定缓存 → 上传。返回目标消息；异常原样抛出（网络错误由上层断网恢复）。"""
    try:
        return await _send_file(client, dst_chat_id, msg.media, caption=caption or None)
    except Exception:
        if not relay:
            raise
        # 无转发权限 → 下载后上传
        # [FIX-20261227-C4] 续下载：落盘到固定缓存（按媒体唯一ID命名），下过的直接复用、中断留 .part 下次接着用。
        #   原来是 tempfile.mkstemp 随机名 + finally 必删 → 同一个文件换任务/重试就要从 0 重下，
        #   大文件（GB 级）重下几轮就是几个小时纯浪费。
        cache_root = _relay_cache_root()
        key = _media_cache_key(msg)
        fname = getattr(msg, "file", None) and getattr(msg.file, "name", None)
        ext = os.path.splitext(str(fname or ""))[1]
        if not ext:
            # 没原始文件名时按 mime 推后缀，避免落成 .file 让上传后的视频/音频变成"普通文件"无法直接播放
            mime = str(getattr(getattr(msg, "file", None), "mime_type", "") or "").lower()
            ext = (mimetypes.guess_extension(mime) if mime else "") or ""
            if not ext:
                _t = _detect_media_type(msg)
                ext = ".jpg" if _t == "photo" else (".mp4" if _t == "video" else ".file")
            if ext == ".jpe":
                ext = ".jpg"
        tmp = os.path.join(cache_root, key + ext)
        part = tmp + ".part"
        size = int(getattr(getattr(msg, "file", None), "size", 0) or 0)
        try:
            if os.path.exists(tmp) and os.path.getsize(tmp) > 0 and (not size or os.path.getsize(tmp) >= size):
                logger.info("♻️ 复用已下载缓存 %s（%s 字节，免重下）", os.path.basename(tmp), os.path.getsize(tmp))
                return await _send_file(client, dst_chat_id, tmp, caption=caption or None)
            _relay_cache_gc(keep=tmp)
            path = await client.download_media(msg, file=part)
            if not path or not os.path.exists(path):
                raise
            try:
                os.replace(path, tmp)
            except Exception:
                tmp = path
            return await _send_file(client, dst_chat_id, tmp, caption=caption or None)
        except Exception:
            # 失败保留 .part 供下次续；只丢掉 0 字节的空壳
            try:
                if os.path.exists(part) and os.path.getsize(part) == 0:
                    os.remove(part)
            except Exception:
                pass
            raise


async def _fetch_msgs_batch(client, src_chat_id, msg_ids, task_id=None):
    """聚合模式批量拉取消息（每批 FETCH_BATCH 条），返回 {msg_id: msg}。
    网络错误走断网恢复后重试（最多 3 次）；FloodWait 等待。"""
    out = {}
    for i in range(0, len(msg_ids), FETCH_BATCH):
        chunk = msg_ids[i:i + FETCH_BATCH]
        retry = 0
        while True:
            try:
                msgs = await _get_messages(client, src_chat_id, ids=chunk)
                for m in msgs:
                    if m:
                        out[m.id] = m
                break
            except _FLOOD_CATCH as e:
                logger.warning("⏳ FloodWait %s 秒，等待后继续", e.seconds)
                await asyncio.sleep(min(int(getattr(e, "seconds", 30) or 30), 300))
                retry += 1
                if retry >= 3:
                    logger.error("❌ FloodWait 多次后放弃本批 %s 条", len(chunk))
                    break
            except Exception as e:
                if _is_network_error(e) and retry < 3:
                    retry += 1
                    on_network_error()
                    if task_id:
                        await _wait_for_network(task_id)
                    else:
                        await asyncio.sleep(int(os.getenv("PROMOTE_RETRY_WAIT", "15")))
                    continue
                logger.warning("⚠️ 批量拉取消息失败（%s 条段）: %s", len(chunk), e)
                break
    return out


_dst_cache = {}   # dst_chat_id -> 解析实体缓存（同目标群只 get_entity 一次，避免每次相册刷屏+重复网络请求）


async def _send_album(client, group_msgs, dst_chat_id, caption=None, relay=False, cfg=None):
    """媒体组相册发送：同一 grouped_id 的多条媒体 → send_file(album=True) 合成一条相册。
    失败自动回退逐条单发（保证不丢）；relay=True 时回退走"下载后上传"（来源群禁止转发兜底）。
    返回 (ok, sent_msgs, ok_src)：ok_src 与 sent_msgs 顺序对应的"确实发成功"的来源消息。
    [FIX-20261227-C6] 原来只返回 (ok, sent_msgs)，ok 只要有一条成功就 True，上层于是
    把整个相册当成功、把失败成员也写进"目标群已有"索引 → 这些文件以后永久被跳过。
    现在把逐成员结果交出去，上层只能按 ok_src 记账。"""
    media_list = [m.media for m in group_msgs if m and m.media]
    src_list = [m for m in group_msgs if m and m.media]
    if not media_list:
        return False, [], []
    try:
        # 目标群实体缓存：同 dst 只 get_entity 一次（避免每个相册重复解析→日志刷屏+多余网络请求）
        _dst_target = _dst_cache.get(dst_chat_id)
        if _dst_target is None:
            try:
                _dst = await _get_entity(client, dst_chat_id)
                logger.info("🔎 [相册] get_entity 解析成功 dst=%s -> %s", dst_chat_id, type(_dst).__name__)
                _dst_cache[dst_chat_id] = _dst
                _dst_target = _dst
            except Exception as _pe:
                logger.error("❌ [相册] get_entity 失败 dst=%s: %s", dst_chat_id, _pe)
                _dst_target = dst_chat_id
        sent = await _send_file(client, _dst_target, media_list, caption=caption or None)
        if isinstance(sent, (list, tuple)):
            _sl = [m for m in sent if m]
        else:
            _sl = [sent] if sent else []
        if not _sl:
            # RPC 没抛异常但没拿到回执：保守按"已发出"处理，避免重复发送
            return True, [], list(src_list)
        _n = min(len(_sl), len(src_list))
        return True, _sl, list(src_list[:_n])
    except _FLOOD_CATCH as e:
        logger.warning("⏳ FloodWait %s 秒，等待后继续", e.seconds)
        await asyncio.sleep(min(int(getattr(e, "seconds", 30) or 30), 300))
        raise
    except Exception as e:
        if _is_network_error(e):
            raise
        # album 失败回退：逐条单发（数量对不上也保证内容送达）
        logger.warning("⚠️ 相册发送失败（%s 条）回退逐条: %s", len(group_msgs), e)
        ok = 0
        sent_msgs = []
        ok_src = []
        for m in src_list:
            try:
                sm = await _send_media_relay(client, dst_chat_id, m, relay=relay)
                ok += 1
                ok_src.append(m)
                if sm:
                    sent_msgs.append(sm)
            except Exception as e2:
                logger.warning("⚠️ 相册回退单发失败 msg=%s: %s", m.id, e2)
        return ok > 0, sent_msgs, ok_src


async def _send_promo(client, dst_chat_id, cfg, task_id=None):
    """按配置插入 1 条推广消息：
    promo_mode=0 → 转发指定内容（群链接+消息ID：promo_src_chat_id + promo_msg_id）；
    promo_mode=1 → 发送自定义文案 promo_text。task_id 非空时记录发送（撤回可覆盖推广消息）。"""
    from features.gfiles import promote_db as pdb
    rec = []
    try:
        mode = int(cfg.get("promo_mode") or 0)
        src = cfg.get("promo_src_chat_id")
        mid = cfg.get("promo_msg_id")
        if mode == 0 and src and mid:
            m = await _get_messages(client, int(src), ids=int(mid))
            if m and m.media:
                sm = await _send_file(client, dst_chat_id, m.media, caption=(m.message or None))
                rec.append((int(src) if src else None, int(mid) if mid else None, dst_chat_id, sm.id if sm else 0, "promo"))
            elif m and m.message:
                sm = await _send_message(client, dst_chat_id, m.message)
                rec.append((int(src) if src else None, int(mid) if mid else None, dst_chat_id, sm.id if sm else 0, "promo"))
            else:
                logger.warning("⚠️ 推广指定消息无内容 src=%s id=%s", src, mid)
        else:
            text = (cfg.get("promo_text") or "").strip()
            if text:
                sm = await _send_message(client, dst_chat_id, text)
                rec.append((None, None, dst_chat_id, sm.id if sm else 0, "promo"))
        logger.info("📣 已插入推广消息（配置 #%s）", cfg.get("id"))
        if task_id and rec:
            pdb.record_sends(task_id, rec)
    except _FLOOD_CATCH as e:
        await asyncio.sleep(min(int(getattr(e, "seconds", 30) or 30), 300))
    except Exception as e:
        logger.warning("⚠️ 推广插入失败: %s", e)


async def _run_items(manager, client, task, cfg, items, album_mode=True, full_total=None, base_files=0, reuse_dropped=0,
                     scan_line=""):
    """逐条/聚合执行重发（含限流/推广插入/进度/停止检查/失败自动重试+最后统一重试）。
    album_mode=True：同一媒体组聚合为相册发送（勾选集合内聚合）；False：逐条单发（原行为）。
    reuse_dropped：启动时被"跨任务复用"剔除的条数（已发到本目标群），计入已检查但不进分母。"""
    from features.gfiles import promote_db as pdb
    # [FIX-20261201-G] 删除两个"读了永远不用"的死配置（PROMOTE_SEND_INTERVAL / PROMOTE_FETCH_BATCH）：
    #   历史上改成 wait_sec/rand_sec 逐条随机间隔后它们已失效，留着只会让人以为调它有用。
    #   真正生效的是下方 send_wait / send_rand（PROMOTE_SEND_WAIT / PROMOTE_SEND_RAND）。
    CHECK_EVERY = int(manager.config.get("PROMOTE_CHECK_EVERY", "1") or 1)
    PROGRESS_EVERY = int(manager.config.get("PROMOTE_PROGRESS_EVERY", "1") or 1)
    # 分批自动休息（2026-10-12）：删除原 MAX_TASK_SEND 总量上限（不截断整群，10 万也能转完），
    # 改为"每批 batch_min~batch_max 条 → 休息 rest_min~rest_max 分钟"循环，直到转完。
    # 优先级：任务参数(batch_min/max、rest_min/max，>0 生效) → .env 全局默认 → 内置默认。
    # 计数口径：按转发动作次数（相册聚合一组算 1 次、单文件 1 次），聚合模式下同样触发分批休息。
    def _range_int(v, default):
        try:
            return int(v or 0) if int(v or 0) > 0 else int(default or 0)
        except (TypeError, ValueError):
            return int(default or 0)
    batch_min = max(1, _range_int(task.get("batch_min"), manager.config.get("PROMOTE_BATCH_MIN", "300") or 300))
    batch_max = max(1, _range_int(task.get("batch_max"), manager.config.get("PROMOTE_BATCH_MAX", "800") or 800))
    rest_min = max(1, _range_int(task.get("rest_min"), manager.config.get("PROMOTE_REST_MIN", "8") or 8))
    rest_max = max(1, _range_int(task.get("rest_max"), manager.config.get("PROMOTE_REST_MAX", "15") or 15))
    if batch_max < batch_min:
        batch_min, batch_max = batch_max, batch_min
    if rest_max < rest_min:
        rest_min, rest_max = rest_max, rest_min
    # 批内单条间隔（2026-10-12）：每条转发后 wait_sec + 0~rand_sec 秒随机，模拟人工节奏。
    # 优先级：任务参数(wait_sec/rand_sec，>0 生效) → .env 全局默认 → 内置默认(8/6)。
    send_wait = _range_int(task.get("wait_sec"), manager.config.get("PROMOTE_SEND_WAIT", "8") or 8)
    send_rand = _range_int(task.get("rand_sec"), manager.config.get("PROMOTE_SEND_RAND", "6") or 6)
    import random as _random
    # 仅转发任务启用分批休息；下载/撤回不休息；清单 >1 条才休息（单条/重试单发任务不休息）
    _act = str(task.get("action") or "forward").lower()
    batch_target = _random.randint(batch_min, batch_max) if (len(items) > 1 and _act == "forward") else None
    batch_count = 0
    src = task["src_chat_id"]
    dst = task["dst_chat_id"]
    send_by = "bot" if str(task.get("send_by") or (cfg or {}).get("send_by") or "user") in ("bot", "Bot", "BOT") else "user"
    # 🆕 目标群查重：发送前先扫一遍目标群，把已有文件登记进索引，再从本次清单里剔掉
    _dd = (cfg or {}).get("dst_dedup")
    dst_dedup_on = True if _dd is None else bool(int(_dd or 0))
    if dst_dedup_on and client and dst:
        try:
            _lim = int((cfg or {}).get("dst_scan_limit") or 300)
            pdb.update_task_progress(task["id"], result="核对目标群新增（秒级）...")
            await ensure_dst_index(client, dst, limit=_lim, incremental=True)
        except Exception as e:
            logger.warning("⚠️ 目标群索引准备失败（继续按原逻辑发送）: %s", e)
    total = full_total if full_total is not None else len(items)
    sent = failed = skipped = 0
    # [FIX-20261227-P1] 计数口径统一为「消息条数 = 文件数」（扫描只收有媒体的消息，一条消息即一个文件）：
    #   ① processed 改为按单元内消息数累加（原来相册只 +1，导致「已拉取 400 条」比「已转发 566 个文件」还小，看着像重复）；
    #   ② processed 起步即含"跨任务复用剔除"的条数，分母固定为扫描全量，进度才能走到 100%。
    processed = int(reuse_dropped or 0)
    sent_files = base_files   # 续传时从已转文件数起步，显示连续（聚合相册按组内文件数累计）
    stop = False
    # [FIX-20261228-S1] 终止原因：3=被看门狗判卡死终止 / 4=用户点停止（收尾据此写对状态）
    term_status = 4

    def _unit_len(u):
        """单元覆盖的消息（= 文件）条数：相册按成员计，单条计 1"""
        return len([x for x in u if x]) if isinstance(u, list) else 1

    def _scan_text():
        """[FIX-20261227-S3] 扫描进度：清单从哪来、多少条（三行结构的第一行）"""
        _l = (scan_line or "").strip()
        if _l:
            return _l
        return "扫描进度：本次不扫描（使用指定清单 %d 条）" % int(full_total or len(items))

    def _pull_text():
        """[FIX-20261227-P1] 拉取进度：分母固定扫描全量，剔除数单列，不再随剔除变分母"""
        _drop = int(reuse_dropped or 0)
        _extra = ("，已判重剔除 %d" % _drop) if _drop > 0 else ""
        return "拉取进度：已拉取 %d/%d 条（跳过 %s 次，失败 %s 次%s）" % (processed, total, skipped, failed, _extra)

    def _fwd_text():
        """[FIX-20261227-P1/S3] 转发进度：只报实时文件数 + 剩余，不显示发送次数
        （次数在重启瞬间会从 0 起算，出现「2277 个文件（0 次发送）」的怪显示，用户明确否掉）"""
        _left = max(0, int(total) - int(processed))
        return "转发进度：已转发 %s 个文件 · 剩余 %d 个文件" % (sent_files, _left)

    pdb.update_task_progress(task["id"], total=total,
                             result=(_scan_text() + "\n\n拉取进度：准备中\n\n转发进度：准备中"))

    rec = []          # 发送记录缓存 [src_chat, src_msg, dst_chat, dst_msg, kind]
    def _flush_rec():
        nonlocal rec
        if rec:
            try:
                pdb.record_sends(task["id"], rec)
                rec = []
            except Exception as e:
                logger.warning("⚠️ 写入发送记录失败: %s", e)

    mid_list = [it["msg_id"] for it in items]
    # 边拉边发：按任务设置的batch_size分批拉，拉完一批立即发送该批，不等全部拉完。
    # 顺序保持扫描清单顺序（msg_id DESC 最新在前），不重新全局排序。
    batch_size = max(1, int(task.get("batch_size") or 100))
    batch_total = len(mid_list)
    batch_processed = 0   # 当前已拉取的条数（含跳过/失败）
    failed_units = []     # 收集失败单元，最后统一重试
    _sf_rows = []         # 跳过/失败明细缓存 [ (src_chat, src_msg, kind, reason), ... ]，落库用

    def _flush_sf():
        """把累积的跳过/失败明细写入 promote_skip_fail（幂等）"""
        nonlocal _sf_rows
        if _sf_rows:
            try:
                pdb.record_skip_fail(task["id"], _sf_rows)
                _sf_rows = []
            except Exception as e:
                logger.warning("⚠️ 写入跳过/失败明细失败: %s", e)

    def _sf(src_msg_id, kind, reason, msg=None, dst_msg_id=0):
        """追加一条跳过/失败明细（src_msg_id 为 None 时仅计数不落明细）
        [FIX-20261115-SF] 同时带上文件名/大小/目标群已有那条的 msg_id，详情页才能显示成人看得懂的条目"""
        if src_msg_id is not None:
            name, size = _msg_meta(msg)
            _sf_rows.append((src, src_msg_id, kind, reason or "", name, size, int(dst_msg_id or 0)))

    def _sf_unit(u, kind, reason, dst_chat_id=None):
        """[FIX-20261115-SF] 整单元落明细：单条 or 相册（相册逐成员记，不再整组吞掉）"""
        from features.gfiles import promote_db as pdb
        if isinstance(u, list):
            for m in u:
                if not m:
                    continue
                d = _msg_doc_id(m)
                _sf(m.id, kind, reason, msg=m,
                    dst_msg_id=(pdb.dst_msg_id_of(dst_chat_id, d) if (dst_chat_id and d) else 0))
        else:
            m = u if hasattr(u, "media") else None
            mid = getattr(m, "id", None) if m is not None else (u if isinstance(u, int) else getattr(u, "id", None))
            d = _msg_doc_id(m) if m is not None else None
            _sf(mid, kind, reason, msg=m,
                dst_msg_id=(pdb.dst_msg_id_of(dst_chat_id, d) if (dst_chat_id and d) else 0))

    def _progress(pull_text, fwd_text):
        """[FIX-20261227-S3] 三行结构：扫描进度 / 拉取进度 / 转发进度
        （空行隔开，前端 white-space:pre-line 渲染成三块）"""
        pdb.update_task_progress(
            task["id"], processed=processed, success=sent, success_files=sent_files,
            failed=failed, skipped=skipped,
            result=(_scan_text() + "\n\n" + pull_text + "\n\n" + fwd_text),
        )

    async def _send_one_unit(u, send_by="user"):
        """发送一个单元（u 为 list=相册组 / Message/int=单条）。
        返回 (result, sent_msgs, reason, ok_src)；result: ok/fail/skip/net
        ok_src = 确实发成功的来源消息列表（相册可能是成员的子集）
        send_by=user → user会话发送；send_by=bot → 单文件用 Bot API（相册强制user保持样式）"""
        try:
            if isinstance(u, list):
                first = u[0]
                caption = None
                if cfg:
                    album_mids = [m.id for m in u if m]
                    caption = _build_caption(
                        first, cfg.get("caption_mode"), cfg.get("custom_text"),
                        bool(cfg.get("tag")), bool(cfg.get("filename")), album_mids,
                        msgs=[m for m in u if m])
                # 相册强制用 user 发送（保持相册样式），无论 send_by
                ok, sent_msgs, ok_src = await _send_album(client, u, dst, caption, relay=bool((cfg or {}).get("relay_download")), cfg=cfg)
                if ok:
                    return "ok", sent_msgs, "", ok_src
                return "fail", [], "相册发送失败", []
            else:
                # [FIX-20261024-D-07] u 已是 Message 对象时直接用，避免重复 _get_messages 多一轮往返
                if hasattr(u, "media"):
                    m = u
                    msg_id = m.id
                else:
                    msg_id = u if isinstance(u, int) else getattr(u, "id", None)
                    m = await _get_messages(client, src, ids=msg_id)
                if not m:
                    return "skip", [], "消息不存在/已删除", []
                if not m.media:
                    return "skip", [], "无媒体（消息无附件）", []
                caption = _build_caption(m, (cfg or {}).get("caption_mode"), (cfg or {}).get("custom_text"), bool((cfg or {}).get("tag")), bool((cfg or {}).get("filename")), [m.id] if m else None) if cfg else None
                if send_by == "bot":
                    bot = _get_bot(manager)
                    if bot is None:
                        logger.warning("⚠️ 选 bot 发送但无 bot 实例，回落 user 发送 msg=%s", msg_id)
                    else:
                        ok, bot_msg = await _send_via_bot(bot, client, m, dst, caption=caption or None)
                        if ok and bot_msg is not None:
                            return "ok", [bot_msg], "", [m]
                        if not ok:
                            # bot 发送失败 → 回落 user（保证不丢）
                            sent_msg = await _send_media_relay(client, dst, m, caption=caption or None, relay=bool((cfg or {}).get("relay_download")))
                            return ("ok", [sent_msg], "", [m]) if sent_msg else ("fail", [], "bot与user均发送失败", [])
                sent_msg = await _send_media_relay(client, dst, m, caption=caption or None, relay=bool((cfg or {}).get("relay_download")))
                if sent_msg:
                    return "ok", [sent_msg], "", [m]
                return "fail", [], "发送返回为空", []
        except _FLOOD_CATCH as e:
            await asyncio.sleep(min(int(getattr(e, "seconds", 30) or 30), 300))
            return "fail", [], "触发频率限制(FloodWait)", []
        except Exception as e:
            if _is_network_error(e):
                return "net", [], "网络错误", []
            if isinstance(u, list):
                logger.error("❌ 相册转发失败（%s 条）: %s", len(u), e)
            else:
                logger.error("❌ 重发失败 msg=%s: %s", u if isinstance(u, int) else getattr(u, "id", None), e)
            return "fail", [], "发送异常: %s" % (str(e)[:60]), []

    async def _retry_unit(unit):
        """重试一个失败单元（重新拉取后发送）。unit: {'type':'album','mids':[...]} 或 {'type':'single','mid':int}
        返回 (result, sent_msgs, reason, ok_src)"""
        try:
            if unit["type"] == "album":
                mids = unit.get("mids") or []
                msgs = await _fetch_msgs_batch(client, src, mids, task_id=task["id"])
                u = [msgs[mm] for mm in mids if msgs.get(mm)]
                if not u:
                    return "skip", [], "相册消息不存在/已删除", []
                return await _send_one_unit(u, send_by="user")
            else:
                mid = unit.get("mid")
                return await _send_one_unit(mid, send_by=send_by)
        except _FLOOD_CATCH as e:
            await asyncio.sleep(min(int(getattr(e, "seconds", 30) or 30), 300))
            return "fail", [], "触发频率限制(FloodWait)", []
        except Exception as e:
            if _is_network_error(e):
                return "net", [], "网络错误", []
            logger.error("❌ 重试失败 unit=%s: %s", unit.get("mid") or unit.get("mids"), e)
            return "fail", [], "重试异常: %s" % (str(e)[:60]), []

    async def _apply_ok(u, sent_msgs, ok_src=None):
        """发送成功后的统计与记录（不重复加 processed，由调用处统一管理）
        [FIX-20261227-C6] ok_src 给了就按它记账：相册部分成功时只统计/登记真正发出去的成员，
        没成功的成员记失败明细，且不进任何「已转过」索引（否则以后被永久跳过）。"""
        nonlocal sent, sent_files
        sent += 1
        if isinstance(u, list):
            _members = [m for m in u if m]
            if ok_src is None:
                sent_files += len(u)
                _ok = _members
            else:
                _ok = [m for m in ok_src if m]
                sent_files += len(_ok)
                if len(_ok) < len(_members):
                    _okids = {id(m) for m in _ok}
                    for _m in _members:
                        if id(_m) not in _okids:
                            _sf(_m.id, "fail", "相册部分成员发送失败", msg=_m)
        else:
            sent_files += 1
            if ok_src is not None:
                _ok = [m for m in ok_src if m]
            else:
                _ok = [u] if hasattr(u, "media") else []
        # 文件ID去重标记：cfg 开启跳过重复时，记录本次已转文件（防自动监听/后续整群重复）
        try:
            if cfg and int(cfg.get("skip_dup") or 0):
                for mm in _ok:
                    dd = _msg_doc_id(mm)
                    if dd is not None:
                        pdb.mark_dup(cfg["id"], src, dd, dst)
        except Exception as e:
            logger.warning("⚠️ 记录跳过重复失败: %s", e)
        # 🆕 目标群索引：无论规则是否开 skip_dup，都把"实际已进目标群"的文件登记下来（带真实 msg_id）
        try:
            mark_dst_index(dst, u, sent_msgs, ok_src=(_ok if ok_src is not None else None))
        except Exception as e:
            logger.warning("⚠️ 登记目标群索引失败: %s", e)
        if sent_msgs:
            for m, sm in zip(_ok, sent_msgs):
                mid0 = getattr(m, "id", None) if m is not None else None
                rec.append((src, mid0, dst, _dst_msg_id(sm), "file"))
        promo_every = int((cfg or {}).get("promo_every") or 0) if cfg else 0
        if cfg and promo_every > 0 and sent % promo_every == 0:
            await _send_promo(client, dst, cfg, task["id"])

    # ================= 主循环：边拉边发 =================
    _merged_ids = set()   # 已并入前面批次一起发过的相册成员：后面再遇到时直接跳过，避免重复发
    for i in range(0, len(mid_list), batch_size):
        if stop:
            break
        raw_batch = mid_list[i:i+batch_size]
        already = [x for x in raw_batch if x in _merged_ids]
        batch = [x for x in raw_batch if x not in _merged_ids]
        batch_processed += len(already)
        if not batch:
            continue
        msgs = await _fetch_msgs_batch(client, src, batch, task_id=task["id"])
        # [FIX-20261113] 相册跨批次补组：本批最后一条若属于相册，往后多探最多 15 条，
        # 同 grouped_id 的成员并进来一起发，避免一个相册被批次边界劈成两组。
        last_m = msgs.get(batch[-1])
        gid_tail = getattr(last_m, "grouped_id", None) if last_m else None
        extra_ids = []
        if gid_tail:
            j = i + len(raw_batch)
            probe = [x for x in mid_list[j:j + 15] if x not in _merged_ids]
            if probe:
                pmsgs = await _fetch_msgs_batch(client, src, probe, task_id=task["id"])
                for pmid in probe:
                    pm = pmsgs.get(pmid)
                    if pm is not None and getattr(pm, "grouped_id", None) == gid_tail:
                        msgs[pmid] = pm
                        extra_ids.append(pmid)
                    else:
                        break
        gmap = {}
        single_msgs = []
        for mid in batch + extra_ids:
            m = msgs.get(mid)
            if mid not in extra_ids:
                batch_processed += 1
            if not m or not m.media:
                skipped += 1
                processed += 1
                # 记录跳过明细（详情页定位跳过原因）：消息不存在 vs 无媒体
                _sf(mid, "skip", "消息不存在" if not m else "无媒体", msg=m)
                continue
            gid = getattr(m, "grouped_id", None)
            if gid:
                gmap.setdefault(gid, []).append(m)
            else:
                single_msgs.append(m)
        if extra_ids:
            _merged_ids.update(extra_ids)
            logger.info("🧩 相册跨批次补组：本批末尾相册并入后面 %s 条成员", len(extra_ids))
        for gl in gmap.values():
            gl.sort(key=lambda x: x.id)
        units = []
        for gl in gmap.values():
            units.append(gl)
        for m in single_msgs:
            units.append(m)
        # 拉取进度（样式B第一行）：分母固定扫描全量（[FIX-20261227-P1]）
        _progress(_pull_text(), _fwd_text())
        # 立即发送这一批
        for u in units:
            # 停止检查（每 CHECK_EVERY 条）
            if processed % CHECK_EVERY == 0:
                cur = pdb.get_task(task["id"])
                # [FIX-20261228-S1] 同时认 status=3（看门狗判卡死）：既然判死就真的退出，
                # 否则会出现"页面显示失败、实际还在发"的自相矛盾
                if cur and cur["status"] in (3, 4):
                    term_status = 3 if cur["status"] == 3 else 4
                    _flush_rec()   # 先把已转的写入发送记录，保证"继续"续传能识别断点、不重复转发
                    _flush_sf()    # [FIX-20261115-SF] 停止时也把已产生的明细落库，别白攒
                    stop = True
                    break

            # 🆕 目标群查重：本次要发的文件已在目标群 → 剔除（相册只补发缺失成员）
            if dst_dedup_on:
                try:
                    keep, dropped = filter_dst_dups(u, dst)
                except Exception as e:
                    logger.warning("⚠️ 目标群查重失败（按原样发送）: %s", e)
                    keep, dropped = u, 0
                if dropped:
                    if keep is None or (isinstance(keep, list) and not keep):
                        skipped += 1
                        processed += _unit_len(u)
                        # [FIX-20261115-SF] 整单元被剔除：相册也逐成员落明细（原来只记纯单条）
                        _sf_unit(u, "skip", "目标群已存在(同文件)", dst_chat_id=dst)
                        if processed % PROGRESS_EVERY == 0:
                            _progress(_pull_text(), _fwd_text())
                        continue
                    if isinstance(keep, list) and len(keep) != len(u):
                        skipped += len(u) - len(keep)
                        # [FIX-20261115-SF] 相册里被剔除的成员逐条落明细（原来只加计数，明细里查不到）
                        _keep_ids = {m.id for m in keep}
                        for _m in u:
                            if not _m or _m.id in _keep_ids:
                                continue
                            _d = _msg_doc_id(_m)
                            _sf(_m.id, "skip", "目标群已存在(同文件)", msg=_m,
                                dst_msg_id=(pdb.dst_msg_id_of(dst, _d) if _d else 0))
                        logger.info("📇 相册剔除已在目标群的 %s 个成员（剩 %s 个待发）", len(u) - len(keep), len(keep))
                    u = keep

            # [FIX-20261227-C8] 单元发送加硬超时：悬空请求不再拖死整条任务（超时 → "timeout" 分支核实）
            try:
                result, sent_msgs, reason, ok_src = await asyncio.wait_for(
                    _send_one_unit(u, send_by=send_by), timeout=UNIT_RPC_TIMEOUT)
            except asyncio.TimeoutError:
                logger.error("⏱ 单元发送 RPC 超时 %ss（进入核实流程，不盲目重发）", UNIT_RPC_TIMEOUT)
                result, sent_msgs, reason, ok_src = "timeout", [], "RPC 超时（未确认是否已送达）", []
            if result == "net":
                on_network_error()
                # [FIX-20261024-D-03] net 错误不再直接 continue 丢条：计入 failed，
                # 断网恢复后由 _wait_for_network 返回，本条已被循环跳过 → 记为部分失败，
                # 避免"不重试不计失败"导致永久丢失。
                # [FIX-20261113] 补两件事：写清是哪条（失败明细可查）、塞进最后统一重试名单。
                failed += 1
                mids = [m.id for m in u if m] if isinstance(u, list) else [u if isinstance(u, int) else getattr(u, "id", None)]
                for _m0 in mids:
                    _sf(_m0, "fail", "网络错误")
                failed_units.append({
                    "type": "album" if isinstance(u, list) else "single",
                    "mids": mids if isinstance(u, list) else None,
                    "mid": mids[0] if not isinstance(u, list) else None,
                })
                await _wait_for_network(task["id"])
                continue
            if result == "ok":
                await _apply_ok(u, sent_msgs, ok_src)
                processed += _unit_len(u)
                # 分批自动休息：每满一批（batch_target 条，随机）→ 休息 rest_min~rest_max 分钟（随机），再继续下一批。
                # 不截断总量，循环直到整个清单转完；休息拆小段每 20 秒检查一次停止请求，可被随时中断。
                batch_count += 1
                if batch_target is not None and batch_count >= batch_target:
                    rest_s = _random.randint(rest_min * 60, rest_max * 60)
                    pdb.update_task_progress(
                        task["id"], processed=processed, success=sent, success_files=sent_files,
                        result="已转发 %s 个文件，休息 %.1f 分钟防风控..." % (sent_files, rest_s / 60.0),
                    )
                    _stopped = False
                    while rest_s > 0:
                        step = min(20, rest_s)
                        await asyncio.sleep(step)
                        rest_s -= step
                        cur = pdb.get_task(task["id"])
                        # [FIX-20261228-S1] 休息期内也认 status=3（被判卡死就当场收工）
                        if cur and cur["status"] in (3, 4):
                            term_status = 3 if cur["status"] == 3 else 4
                            _stopped = True
                            break
                    if _stopped:
                        stop = True
                        break
                    batch_count = 0
                    batch_target = _random.randint(batch_min, batch_max)
                    pdb.update_task_progress(task["id"], processed=processed, success=sent, success_files=sent_files,
                                             result="休息结束，继续转发（下一批 %s 条）..." % batch_target)
            elif result == "timeout":
                # [FIX-20261227-C8] RPC 悬空超时：可能已送达、也可能真没发出去，不能瞎重发。
                # 先强制刷新目标群索引核实：文件已在目标群 → 记 skip（绝不重复）；否则记失败进收尾重试。
                _mids_t = [m.id for m in u if m] if isinstance(u, list) else [u if isinstance(u, int) else getattr(u, "id", None)]
                _found_t = False
                try:
                    await ensure_dst_index(client, dst, limit=300, force=True)
                    _found_t = bool(dst_has(u, dst))
                except Exception as _te:
                    logger.warning("⚠️ 超时后核实目标群索引失败（按未发处理）: %s", _te)
                if _found_t:
                    skipped += 1
                    processed += _unit_len(u)
                    _sf_unit(u, "skip", "RPC超时但目标群已有该文件", dst_chat_id=dst)
                    logger.warning("⏱ 单元超时、核实目标群已有 → 按跳过记账 %s", _mids_t)
                else:
                    failed += 1
                    processed += _unit_len(u)
                    _sf_unit(u, "fail", reason, dst_chat_id=dst)
                    failed_units.append({
                        "type": "album" if isinstance(u, list) else "single",
                        "mids": _mids_t if isinstance(u, list) else None,
                        "mid": _mids_t[0] if not isinstance(u, list) else None,
                    })
                    logger.error("⏱ 单元 RPC 超时且目标群无该文件 → 记失败、进收尾重试 %s", _mids_t)
            elif result == "skip":
                skipped += 1
                processed += _unit_len(u)
                # [FIX-20261115-SF] 相册也逐成员落明细（原来"相册 skip 无意义"直接丢弃）
                _sf_unit(u, "skip", reason, dst_chat_id=dst)
            else:  # fail → 重试1次
                mids = [m.id for m in u if m] if isinstance(u, list) else [u if isinstance(u, int) else getattr(u, "id", None)]
                unit = {"type": "album" if isinstance(u, list) else "single",
                        "mids": mids if isinstance(u, list) else None,
                        "mid": mids[0] if not isinstance(u, list) else None}
                # [FIX-20261227-C8] 重试也要有超时，否则重试照样能把整条任务挂死
                try:
                    rr, rms, rr_reason, rr_src = await asyncio.wait_for(
                        _retry_unit(unit), timeout=UNIT_RPC_TIMEOUT)
                except asyncio.TimeoutError:
                    rr, rms, rr_reason, rr_src = "timeout", [], "RPC 超时", []
                if rr == "timeout":
                    # 超时不等于失败：先核实目标群有没有，有就当跳过，没有才记失败
                    _found_r = False
                    try:
                        await ensure_dst_index(client, dst, limit=300, force=True)
                        _found_r = bool(dst_has(u, dst))
                    except Exception as _re:
                        logger.warning("⚠️ 重试超时后核实目标群索引失败: %s", _re)
                    rr = "skip" if _found_r else "fail"
                    rr_reason = "RPC超时但目标群已有该文件" if _found_r else (rr_reason or "RPC 超时")
                if rr == "net":
                    on_network_error()
                    await _wait_for_network(task["id"])
                    continue
                if rr == "ok":
                    # 重试成功：重建单元用于记录
                    if isinstance(u, list):
                        _apply_u = u  # 原单元可用（媒体还在）
                        await _apply_ok(_apply_u, rms, rr_src)
                    else:
                        await _apply_ok(u, rms, rr_src)
                    processed += _unit_len(u)
                elif rr == "skip":
                    skipped += 1
                    processed += _unit_len(u)
                    _sf_unit(u, "skip", rr_reason or "重试时无媒体/已删除", dst_chat_id=dst)
                else:
                    failed += 1
                    processed += _unit_len(u)
                    # 记录失败明细（当场+收尾重试都失败，才记为最终失败）；相册逐成员记
                    _sf_unit(u, "fail", rr_reason or reason or "发送失败", dst_chat_id=dst)
                    failed_units.append(unit)

            # 进度回写（每 PROGRESS_EVERY 条）
            if processed % PROGRESS_EVERY == 0:
                _flush_rec()
                _flush_sf()   # [FIX-20261115-SF] 边跑边落库，运行中详情页也能看到（原来只在收尾写）
                _progress(_pull_text(), _fwd_text())
            # 限流间隔：固定等待秒数 + 0~随机N秒
            # [FIX-20261024-D-19] 已删除函数内重复 import random（顶部已 import）
            wait_s = send_wait
            rand_s = send_rand
            # 🚨 命令让行：有命令在跑时先让出最多 2 秒给命令处理，命令结束立即恢复
            #   根治「转发占满连接池 → 命令饿死无响应」（旧僵死重启治标）
            try:
                from core import task_yield
                await task_yield.yield_to_command(wait=2.0)
            except Exception:
                pass
            await asyncio.sleep(wait_s + random.randint(0, max(0, rand_s)))

    _flush_rec()
    _flush_sf()   # [FIX-20261115-SF] 主循环结束先落一次，重试段结束后再落

    # ================= 最后统一重试失败的单元 =================
    if failed_units and not stop:
        retried_ok = 0
        for fu in failed_units:
            # [FIX-20261227-C8] 收尾重试同样加超时；这里超时就是最终失败（不再有下一轮重试）
            try:
                rr, rms, rr_reason, rr_src = await asyncio.wait_for(
                    _retry_unit(fu), timeout=UNIT_RPC_TIMEOUT)
            except asyncio.TimeoutError:
                logger.error("⏱ 收尾重试 RPC 超时 %ss，记最终失败 %s", UNIT_RPC_TIMEOUT, fu)
                rr, rms, rr_reason, rr_src = "fail", [], "RPC 超时（收尾重试未返回）", []
            if rr == "net":
                on_network_error()
                await _wait_for_network(task["id"])
                continue
            if rr == "ok":
                _mids = (fu.get("mids") or []) if fu["type"] == "album" else [fu["mid"]]
                _oks = [m for m in (rr_src or []) if m] if rr_src is not None else None
                _n_need = max(1, len(_mids))
                _n_ok = len(_oks) if (_oks is not None and fu["type"] == "album") else 1
                sent += 1
                sent_files += _n_ok
                if _n_ok >= _n_need:
                    retried_ok += 1
                    failed -= 1
                # [FIX-20261227-C6] 相册只补发成功一部分：failed 不扣，
                # 续扫游标因此不推进，下次重扫把没发出去的补上（已发的靠判重跳过）
                if fu["type"] == "album":
                    _pairs_src = _oks if _oks is not None else _mids
                    if rms:
                        for m2, sm in zip(_pairs_src, rms):
                            rec.append((src, getattr(m2, "id", m2), dst, sm.id, "file"))
                elif rms:
                    rec.append((src, fu["mid"], dst, rms[0].id, "file"))
                # 只清掉确实补发成功的成员的失败明细
                _clr = [getattr(m, "id", m) for m in _oks] if _oks is not None else _mids
                for mm in _clr:
                    pdb.remove_skip_fail(task["id"], mm, kind="fail")
                promo_every = int((cfg or {}).get("promo_every") or 0) if cfg else 0
                if cfg and promo_every > 0 and sent % promo_every == 0:
                    await _send_promo(client, dst, cfg, task["id"])
            elif rr == "skip":
                failed -= 1
                skipped += 1
                # [FIX-20261115-SF] 相册按成员逐个记（原来只看 fu["mid"]，相册那条全是 None 记不上）
                for mm in (fu.get("mids") or ([fu["mid"]] if fu.get("mid") is not None else [])):
                    _sf(mm, "skip", rr_reason or "重试时无媒体/已删除")
            # 最后重试也要节流
            # [FIX-20261024-D-19] 已删除函数内重复 import random（顶部已 import）
            wait_s = send_wait
            rand_s = send_rand
            await asyncio.sleep(wait_s + random.randint(0, max(0, rand_s)))
        _flush_rec()
        _flush_sf()   # 把本次跳过/失败明细落库
        if retried_ok:
            _progress(
                "最后重试：成功补发 %s 条" % retried_ok,
                "转发进度：已转发 %s 次 / %s 个文件" % (sent, sent_files),
            )

    # 收尾（兜底落库：若未进统一重试段，这里也会把明细写入）
    _flush_rec()
    _flush_sf()
    if stop:
        # [FIX-20261228-S1] 终止状态按真实原因写：3=被判卡死，4=用户停止
        _term_txt = "异常终止（进度停滞，已发的靠判重跳过，可点重试续跑）" if term_status == 3 else "已停止"
        pdb.update_task_progress(
            task["id"], status=term_status, processed=processed, success=sent, success_files=sent_files, failed=failed, skipped=skipped,
            result="%s：转发文件 %s/%s（跳过 %s，失败 %s），转发%s次" % (_term_txt, sent_files, total, skipped, failed, sent),
        )
    else:
        # [FIX-20261228-S1] 清单走完 = 完成。个别条目失败只进「失败明细」逐条列，
        # 不再因为 failed>0 就把整个任务记成 status=3（那会让状态栏和按钮全变成失败态）
        pdb.update_task_progress(
            task["id"], status=2, processed=processed, success=sent, success_files=sent_files, failed=failed, skipped=skipped,
            result="完成：转发文件 %s/%s（跳过 %s，失败 %s），转发%s次" % (sent_files, total, skipped, failed, sent),
        )
    return stop


async def run_promote_task(manager, task_id):
    """执行一条待处理任务（status=0）"""
    from features.gfiles import promote_db as pdb

    task = pdb.get_task(task_id)
    # on-demand 下任务已被 process_promote 认领为 status=1（准备中），接受 0/1 都可进入执行
    if not task or task["status"] not in (0, 1):
        return
    # 撤回任务分发给撤回执行器
    if (task.get("type") or "forward") == "recall":
        await run_recall_task(manager, task_id)
        return

    if task["cfg_id"]:
        cfg = pdb.get_config(task["cfg_id"])
    else:
        # 勾选直转任务（cfg_id=0）：caption/标签参数存在任务行里，构造伪 cfg
        cfg = {
            "caption_mode": task.get("caption_mode") or 0,
            "custom_text": task.get("custom_text") or "",
            "tag": task.get("tag") or 0,
            "relay_download": task.get("relay") or 0,
            "filename": task.get("filename") or 0,
            "batch_size": task.get("batch_size") or 100,
            "wait_sec": task.get("wait_sec") or 5,
            "rand_sec": task.get("rand_sec") or 3,
            "promo_every": 0, "promo_mode": 0, "promo_text": "",
        }
    client = None
    if manager.mtproto_client:
        client = manager.mtproto_client.client
    if not client:
        pdb.update_task_progress(task_id, status=3, error="MTProto 未就绪，请先 /mtlogin")
        return

    pdb.update_task_progress(task_id, status=1,
                             result=("扫描进度：正在确定清单...\n\n"
                                     "拉取进度：等待清单\n\n"
                                     "转发进度：等待清单"))
    # [FIX-20261228-S1] 真正开跑就留一行"已续跑"，和上一条终止原因并列成历史，
    # 免得状态是「执行中」、错误栏却只有一条"已终止"看着自相矛盾
    try:
        import time as _t2
        pdb.append_task_error(task_id, "▶ %s 已开始执行（此前的问题仅作记录，本次续跑）"
                              % _t2.strftime("%m-%d %H:%M:%S"))
    except Exception:
        pass

    # [FIX-20261227-P1] 进度口径：分母固定"扫描全量"，复用剔除的条数单独计数
    #   原来把剔除后的剩余条数当分母 → 分母中途从 26,162 变 25,854，用户看到的数字会跳变。
    reuse_dropped = 0     # 启动时被"跨任务复用"剔除的条数（此前已发到本目标群）
    scan_total = None     # 扫描命中全量条数（剔除前），作为拉取/转发的固定分母

    # [FIX-20261227-C6] 续扫游标推迟到"发送结果确认后"才推进。
    # 原来扫完就写游标，发送阶段整批失败（目标群不可访问等）游标已经过去 →
    # 这段消息以后不会再扫，形成静默漏、事后查不出来。
    _pending_cursors = None   # (旧端, 新端)，None 表示本端不推进

    def _advance_cursors(force=False):
        """推进续扫游标。force=True 用于"本段确无待发内容"（无匹配/全部已转过）的收尾；
        其余情况必须等任务正常结束且 failed==0，否则宁可不推进，下次重扫这段。"""
        nonlocal _pending_cursors
        if not _pending_cursors:
            return
        _cid = task.get("cfg_id")
        if not _cid:
            return
        try:
            if not force:
                _t = pdb.get_task(task_id) or {}
                if int(_t.get("failed") or 0) > 0 or int(_t.get("status") or 0) != 2:
                    # [FIX-20261227-S1] 不再因失败/停止拒推进：清单已落 promote_scan_snapshot，
                    # 未发成功的下次从快照清单重发，推进游标不会漏；原来这里 return 会让
                    # scan_offset_id 永远为 0，于是每次都 offset_id=0 全量重扫 26,213 条。
                    logger.warning(
                        "⚠️ 本任务有失败或被停止（status=%s failed=%s），游标仍推进：漏发的靠快照清单+判重补",
                        _t.get("status"), _t.get("failed"))
            _o, _n = _pending_cursors
            if _o:
                pdb.set_scan_offset(_cid, _o)
            if _n:
                pdb.set_last_scan(_cid, _n)
            logger.info("🧭 游标推进 cfg=%s 旧端→%s 新端→%s", _cid, _o, _n)
            _pending_cursors = None
        except Exception as e:
            logger.warning("⚠️ 回写续扫游标失败（不影响本次执行）: %s", e)

    # 手动勾选清单（msg_ids 非空）优先；否则按执行模式取（A/B 直接从 MTProto 拉，C 从缓存）
    exec_mode = (task.get("exec_mode") or "A").upper()
    if (task.get("msg_ids") or "").strip():
        items = [{"msg_id": int(x.strip())} for x in str(task["msg_ids"]).split(",") if x.strip().isdigit()]
        if not items:
            pdb.update_task_progress(task_id, status=3, error="勾选的 msg_ids 为空")
            return
    elif exec_mode in ("A", "B"):
        # [FIX-20261227-C3] 双向续扫 + 游标持久化：
        #   ① 先用 min_id=last_scan 只补"上次扫过之后新进的"内容（不重扫旧段）；
        #   ② 再用 offset_id=scan_offset_id 从上次扫到的最旧位置继续往更旧扫（不从最新重来）；
        #   ③ 扫完把新端/旧端两个游标写回配置，下次任务直接接着走。
        # 原来是单次 iter_messages(limit=窗口) 从最新往旧翻，窗口外的老消息永远进不来，
        # 每次新建任务都从最新重扫、逐条判重空转（任务#2 就是这样白跑 2,332 条）。
        _SCAN_WINDOW = 200000
        cur_new = cur_old = 0
        if task.get("cfg_id"):
            try:
                _c0 = pdb.get_config(task["cfg_id"]) or {}
                cur_new = int(_c0.get("last_scan") or 0)
                cur_old = int(_c0.get("scan_offset_id") or 0)
            except Exception as e:
                logger.warning("⚠️ 读取续扫游标失败（本次按全新扫描处理）: %s", e)
        _filters = task.get("filters") or "all"
        items = []
        seen = set()
        _scan_line = ""   # [FIX-20261227-S3] 三行显示的第一行：扫描进度（清单从哪来、多少条）

        def _scan_tick(n):
            """扫描心跳：三行结构，扫描行报已发现条数（不碰 status，避免打断执行中）"""
            try:
                pdb.update_task_progress(
                    task_id,
                    result=("扫描进度：正在遍历，已发现 " + str(n) + " 条（首次约 5~6 分钟）\n\n"
                            "拉取进度：等待清单\n\n"
                            "转发进度：等待清单"))
            except Exception:
                pass

        # [FIX-20261227-S1] 快照优先：同一来源 + 同一筛选只扫一次，任务重跑/容器重启直接读清单
        _snap = None
        if task.get("cfg_id"):
            try:
                _snap = pdb.get_scan_snapshot(task["cfg_id"], task["src_chat_id"], _filters)
            except Exception as e:
                logger.warning("⚠️ 读取扫描快照失败（本次退回全量扫描）: %s", e)
        _snap_n = 0
        if _snap and _snap.get("msg_ids"):
            for mid in _snap["msg_ids"]:
                if mid not in seen:
                    seen.add(mid)
                    items.append({"msg_id": mid})
            _snap_n = len(items)
            cur_new = max(cur_new, int(_snap.get("new_cursor") or 0))
            cur_old = max(cur_old, int(_snap.get("old_cursor") or 0))
            logger.info("⚡ 复用扫描快照 cfg=%s 命中 %s 条（更新于 %s），启动零扫描直接开跑",
                        task.get("cfg_id"), _snap_n, _snap.get("updated_at"))
            _scan_line = "扫描进度：清单已就绪 %d 条（复用，本次不重扫，更新于 %s）" % (
                _snap_n, _snap.get("updated_at") or "未知")
            pdb.update_task_progress(task_id,
                                     result=(_scan_line + "\n\n拉取进度：准备中\n\n转发进度：准备中"))

            # [FIX-20261227-S2] 启动零扫描：新增探测不再是启动的前置步骤，改成后台延迟执行。
            #   原来启动时同步探一次 min_id（1 秒），性质上仍是"启动先扫一下"（用户明确不认可）。
            #   现在：启动直接读清单开跑；延迟 5 分钟（错开发送起步、避免与发送抢连接）再探新增，
            #   探到的新内容只并入清单（写快照 + 前移 last_scan），本任务不插队、不打断，下一轮自动带上。
            async def _bg_probe_new(_cn, _base_ids):
                try:
                    await asyncio.sleep(int(os.getenv("PROMOTE_PROBE_DELAY", "300")))
                    if int(_cn or 0) <= 0 or not task.get("cfg_id"):
                        return
                    fresh = await _iter_cond_media(
                        client, task["src_chat_id"], _filters, limit=5000, min_id=int(_cn),
                        raise_on_error=False)
                    _new = [it["msg_id"] for it in fresh if it["msg_id"] not in _base_ids]
                    if not _new:
                        logger.info("👀 后台补新增：min_id>%s 无新内容", _cn)
                        return
                    _all = list(_base_ids) + _new
                    _nmax, _omin = max(_all), min(_all)
                    try:
                        pdb.save_scan_snapshot(task["cfg_id"], task["src_chat_id"], _filters,
                                               _all, len(_all), _nmax, _omin)
                        pdb.set_last_scan(task["cfg_id"], _nmax)
                    except Exception as e:
                        logger.warning("⚠️ 后台补新增：写回快照失败: %s", e)
                        return
                    logger.info("👀 后台补新增：发现 %s 条新内容，已并入清单 %s 条（本任务不发，下轮带上）",
                                len(_new), len(_all))
                except Exception as e:
                    logger.warning("⚠️ 后台补新增失败（不影响本次转发）: %s", e)

            try:
                asyncio.create_task(_bg_probe_new(cur_new, list(seen)))
            except Exception as e:
                logger.warning("⚠️ 启动后台补新增任务失败（忽略）: %s", e)
        else:
            if cur_new > 0:
                try:
                    fresh = await _iter_cond_media(
                        client, task["src_chat_id"], _filters,
                        limit=_SCAN_WINDOW, min_id=cur_new, raise_on_error=True, on_progress=_scan_tick)
                except Exception as e:
                    pdb.update_task_progress(task_id, status=3, error="扫描来源群失败（增量段）：%s" % e)
                    return
                for it in fresh:
                    if it["msg_id"] not in seen:
                        seen.add(it["msg_id"])
                        items.append(it)
                logger.info("🧭 续扫[增量] src=%s min_id> %s 命中 %s 条", task["src_chat_id"], cur_new, len(fresh))
            try:
                older = await _iter_cond_media(
                    client, task["src_chat_id"], _filters,
                    limit=_SCAN_WINDOW, offset_id=cur_old, raise_on_error=True, on_progress=_scan_tick)
            except Exception as e:
                pdb.update_task_progress(task_id, status=3, error="扫描来源群失败（往旧段）：%s" % e)
                return
            for it in older:
                if it["msg_id"] not in seen:
                    seen.add(it["msg_id"])
                    items.append(it)
            logger.info("🧭 续扫[往旧] src=%s offset_id=%s 命中 %s 条（合计 %s 条）",
                        task["src_chat_id"], cur_old, len(older), len(items))
            _scan_line = "扫描进度：已扫 %d 条（本次新扫，清单已落库）" % len(items)

        if items and task.get("cfg_id"):
            try:
                _new_end = max(it["msg_id"] for it in items)
                _old_end = min(it["msg_id"] for it in items)
                # [FIX-20261227-S1] 清单落库 + 立刻推进"读边界"游标：
                #   不再把游标推进绑在"发送干净结束"上（一次失败/一次手动停止就永远全扫）。
                #   没发成功的不靠游标兜，靠快照清单 + 目标群判重兜 → 既不重扫，也不漏。
                if (not _snap_n) or len(items) > _snap_n:
                    try:
                        pdb.save_scan_snapshot(task["cfg_id"], task["src_chat_id"], _filters,
                                               [it["msg_id"] for it in items], len(items), _new_end, _old_end)
                        logger.info("💾 扫描快照已落库：%s 条（原 %s 条）", len(items), _snap_n)
                    except Exception as e:
                        logger.warning("⚠️ 写入扫描快照失败（不影响本次执行）: %s", e)
                _pending_cursors = (
                    _old_end if (cur_old == 0 or _old_end < cur_old) else None,
                    _new_end if _new_end > cur_new else None,
                )
                _advance_cursors(force=True)   # 清单已在库里，读边界可以立刻推进
                logger.info("🧭 游标已推进 cfg=%s 新端→%s 旧端→%s", task["cfg_id"], _new_end, _old_end)
            except Exception as e:
                logger.warning("⚠️ 计算/推进续扫游标失败（不影响本次执行）: %s", e)
        if not items:
            _advance_cursors(force=True)
            pdb.update_task_progress(
                task_id, status=2, total=0,
                result="来源群无匹配的媒体（已扫到最旧一条，无新增无遗漏）",
            )
            return
        # [FIX-20261227-C5] 跨任务复用：先剔除"历史上已成功转过"的 msg_id，
        # 省掉逐条向目标群查重再跳过的往返等待（不再靠重复判重空转来"发现"已转过）。
        if task.get("cfg_id"):
            try:
                # [FIX-20261227-C6] 带上目标群：只剔除"已发到本目标群"的消息，
                # 否则换新群时老群的成功记录会把整批源消息误剔除，新群永久收不到。
                done = pdb.get_sent_src_ids(task["src_chat_id"], task.get("dst_chat_id"))
                if done:
                    _n0 = len(items)
                    items = [it for it in items if it["msg_id"] not in done]
                    # [FIX-20261227-P1] 全量分母 = 剔除前条数；剔除数单独计数（分子含它，进度才能走满）
                    scan_total = _n0
                    reuse_dropped = _n0 - len(items)
                    logger.info("♻️ 跨任务复用：%s 条此前已转过，本次待处理 %s 条（原 %s 条）",
                                reuse_dropped, len(items), _n0)
            except Exception as e:
                logger.warning("⚠️ 跨任务复用过滤失败（按原清单执行）: %s", e)
        if not items:
            _advance_cursors(force=True)
            pdb.update_task_progress(
                task_id, status=2, total=0,
                result="本次扫描范围内全部已转发过，无重复动作",
            )
            return
    else:  # C 全量扫描（走缓存列表，可浏览勾选）
        items = _load_source_list(task["src_chat_id"], task.get("filters") or "all")
        if not items:
            pdb.update_task_progress(
                task_id, status=2, total=0,
                result="清单为空（来源群未扫描或筛选无匹配，请先在群文件查询里扫描来源群）",
            )
            return
        _scan_line = "扫描进度：本次不扫描（使用指定清单 %d 条）" % len(items)

    # 动作=download：仅下载到下载目录，不转发不插推广
    action = (task.get("action") or "forward").lower()
    if action == "download":
        await _run_cond_download(client, task["src_chat_id"], [it["msg_id"] for it in items], task_id)
        return

    # 断点续传：若该任务已有成功发送记录，剔除已转的 src_msg_id，从断点继续，不重复转发
    full_total = scan_total   # [FIX-20261227-P1] 分母固定为扫描全量（剔除前），续传/续扫都不缩成剩余
    base_files = 0         # 已转文件数（续传时作为 sent_files 起点，显示从断点继续）
    try:
        done_ids = {s.get("src_msg_id") for s in pdb.get_sends_by_task(task_id) if s.get("src_msg_id") is not None}
        if done_ids:
            _before = len(items)
            items = [it for it in items if it["msg_id"] not in done_ids]
            if not (scan_total and scan_total > 0):
                full_total = _before   # 无扫描全量（手动勾选清单）时才退化成剔除前条数
            base_files = len(done_ids)
            if len(items) != _before:
                logger.info("🔁 断点续传：任务#%s 已成功 %s 条，跳过续跑 %s 条", task_id, len(done_ids), _before - len(items))
            if not items:
                pdb.update_task_progress(
                    task_id, status=2, total=_before, success=len(done_ids),
                    result="已完成（%s 条此前已全部转发成功）" % len(done_ids),
                )
                return
    except Exception as e:
        logger.warning("⚠️ 断点续传过滤失败（按全量执行）: %s", e)

    album_mode = 1 if task.get("album") else 0
    # [FIX-20261227-P1] 起步已检查数 = 全量 - 本次待处理条数（复用剔除 + 断点续传都含在内，不重复计）
    _base_checked = max(0, int(full_total or 0) - len(items)) if full_total else 0
    try:
        await _run_items(manager, client, task, cfg, items, album_mode=bool(album_mode),
                         full_total=full_total, base_files=base_files, reuse_dropped=_base_checked,
                         scan_line=_scan_line)
    except Exception as e:
        logger.error("❌ 推广任务 #%s 执行异常: %s", task_id, e)
        pdb.update_task_progress(task_id, status=3, error=str(e))
    # [FIX-20261227-C6] 发送结果确认后才推进续扫游标（有失败则不推进，下次重扫这段）
    _advance_cursors()


async def run_recall_task(manager, task_id):
    """撤回任务：按 src_task_id 查发送记录 → delete_messages 撤回目标群已发内容"""
    from features.gfiles import promote_db as pdb

    task = pdb.get_task(task_id)
    # [FIX-20261024-D-01] 守卫放宽为 status in (0,1)：认领时已置 status=1，
    # 原 status!=0 会导致被认领后空转返回、永久卡 1。
    if not task or task["status"] not in (0, 1):
        return
    src_task_id = task.get("src_task_id")
    if not src_task_id:
        pdb.update_task_progress(task_id, status=3, error="缺少来源任务 ID，无法撤回")
        return
    client = None
    if manager.mtproto_client:
        client = manager.mtproto_client.client
    if not client:
        pdb.update_task_progress(task_id, status=3, error="MTProto 未就绪，请先 /mtlogin")
        return
    sends = pdb.get_sends_by_task(src_task_id)
    if not sends:
        pdb.update_task_progress(task_id, status=2, success=0, total=0, result="该任务没有可撤回的发送记录")
        return

    pdb.update_task_progress(task_id, status=1, total=len(sends), result="准备撤回 %s 条" % len(sends))
    by_dst = {}
    for s in sends:
        # [FIX-20261213-PR] dst_msg_id=0（推广消息没拿到回执时写的占位）不是有效消息 id，
        # 塞进 delete_messages 会让整批删除失败 → 直接剔掉
        if not s.get("dst_msg_id"):
            continue
        by_dst.setdefault(s["dst_chat_id"], []).append(s["dst_msg_id"])
    ok = fail = 0
    for dst, ids in by_dst.items():
        try:
            # [FIX-20261213-PR] 撤回走 client_ops 带锁入口（与取消息/发送共用同一把锁）
            await _delete_messages(client, dst, ids)
            ok += len(ids)
        except _FLOOD_CATCH as e:
            logger.warning("⏳ FloodWait %s 秒，等待后继续", e.seconds)
            await asyncio.sleep(min(int(getattr(e, "seconds", 30) or 30), 300))
            fail += len(ids)
        except Exception as e:
            logger.error("❌ 撤回失败 dst=%s (%s 条): %s", dst, len(ids), e)
            fail += len(ids)
        await asyncio.sleep(1.0)
    if fail:
        pdb.update_task_progress(task_id, status=2, success=ok, failed=fail, result="撤回完成：成功 %s 失败 %s" % (ok, fail))
    else:
        pdb.update_task_progress(task_id, status=2, success=ok, result="撤回完成：成功 %s 条" % ok)


# ---- 配置热更新（保存后由 core.config_runtime 调用）----
def _refresh_from_env():
    """重算本模块的模块级常量（保存配置后由 core.config_runtime 调用）"""
    global UNIT_RPC_TIMEOUT, CHECK_EVERY, FETCH_BATCH
    UNIT_RPC_TIMEOUT = int(os.getenv("PROMOTE_RPC_TIMEOUT", "180"))
    CHECK_EVERY = int(os.getenv("PROMOTE_CHECK_EVERY", "1"))
    FETCH_BATCH = int(os.getenv("PROMOTE_FETCH_BATCH", "100"))

try:
    from core.config_runtime import register_refresher as _reg_cfg_rt
    _reg_cfg_rt(_refresh_from_env)
except Exception:  # pragma: no cover
    pass
