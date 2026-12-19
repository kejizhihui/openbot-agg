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
import os
import random  # [FIX-20261024-D-19] 补顶部 import random（原函数内重复 import）
import re
import time

from telethon.errors import FloodWaitError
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


def _extract_tags(text):
    """提取消息文字中的 #标签，空格连接；无标签返回 ''"""
    if not text:
        return ""
    return " ".join(TAG_RE.findall(text))

SEND_INTERVAL = 3.0       # 连续发送间隔（秒），可调
CHECK_EVERY = 1           # 每 N 条检查一次停止请求（1=每条都查，停止最及时）
PROGRESS_EVERY = 1        # 每 N 条回写一次进度（1=每条回写，进度实时）
FETCH_BATCH = 100         # 聚合模式批量拉取消息的分批大小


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


async def _iter_cond_media(client, src, filters, limit=20000):
    """条件选择拉取：不依赖 media_cache 缓存，直接 iter_messages 按 filters 过滤媒体（最新在前）。
    filters 形如 'all' / 'photo,video,audio,document'；返回 [{'msg_id': int, 'media_type': str}]。
    供执行模式 A(直接开始)/B(先建索引) 使用；C(全量扫描) 走 _load_source_list 缓存。"""
    mt = _parse_filters(filters)
    items = []
    try:
        async for m in client.iter_messages(src, limit=limit):
            if not m or not m.media:
                continue
            t = _detect_media_type(m)
            if mt is not None and t not in mt:
                continue
            items.append({"msg_id": m.id, "media_type": t})
    except Exception as e:
        logger.warning("⚠️ 条件选择拉取来源群失败 src=%s: %s", src, e)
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
        except FloodWaitError as e:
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


async def ensure_dst_index(client, dst_chat_id, limit=300, stale_sec=600, force=False):
    """扫描目标群最近 limit 条消息，把文件ID写入本地索引（幂等累加）。
    同一目标群串行；默认 stale_sec 内不重复扫。返回 {"indexed": n, "top_msg_id": ...}"""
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
        rows, top, lo = [], 0, 0
        try:
            async for m in client.iter_messages(key, limit=int(limit or 300)):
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
        try:
            removed = _pdb.reconcile_dst_files(key, lo, top, [d for d, _ in rows])
            if removed:
                logger.info("🧹 目标群索引核对 dst=%s：清理 %s 条已不存在的记录", dst_chat_id, removed)
        except Exception as e:
            logger.warning("⚠️ 目标群索引核对失败 dst=%s: %s", dst_chat_id, e)
        _pdb.set_dst_state(key, top, indexed=_pdb.count_dst_files(key))
        logger.info("📇 目标群索引更新 dst=%s：本次命中 %s 个文件（库内 %s）",
                    dst_chat_id, len(rows), _pdb.count_dst_files(key))
        return {"indexed": _pdb.count_dst_files(key), "top_msg_id": top}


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


def mark_dst_index(dst_chat_id, u, sent_msgs=None):
    """发送成功后把该单元的文件登记进"目标群已有"索引（同步写库）。
    [FIX-20261113] 有发送回执时把真实的目标群 msg_id 一起落库（原来固定写 0），
    这样 ensure_dst_index 核对时才知道这条属于哪个消息区间。"""
    from features.gfiles import promote_db as _pdb
    pairs = []
    try:
        dst_ids = [_dst_msg_id(sm) for sm in (sent_msgs or [])]
        if isinstance(u, list):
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
    except FloodWaitError as e:
        logger.warning("⏳ FloodWait %s 秒，等待后继续", e.seconds)
        await asyncio.sleep(min(int(getattr(e, "seconds", 30) or 30), 300))
        return "failed"
    except Exception as e:
        if _is_network_error(e):
            raise
        logger.error("❌ 重发失败 msg=%s: %s", msg_id, e)
        return "failed"


async def _send_media_relay(client, dst_chat_id, msg, caption=None, relay=False):
    """发送单条媒体：relay=False 直接引用发送（现状）；relay=True 时若引用发送失败（常见于来源群禁止转发/保护），
    自动降级为 下载到临时文件 → 上传。返回目标消息；异常原样抛出（网络错误由上层断网恢复）。"""
    try:
        return await _send_file(client, dst_chat_id, msg.media, caption=caption or None)
    except Exception:
        if not relay:
            raise
        # 无转发权限 → 下载后上传
        import tempfile
        fname = getattr(msg, "file", None) and getattr(msg.file, "name", None)
        ext = os.path.splitext(fname or "")[1]
        fd, tmp = tempfile.mkstemp(suffix=ext or ".file")
        os.close(fd)
        try:
            path = await client.download_media(msg, file=tmp)
            if not path or not os.path.exists(path):
                raise
            return await _send_file(client, dst_chat_id, path, caption=caption or None)
        finally:
            try:
                if os.path.exists(tmp):
                    os.remove(tmp)
            except Exception:
                pass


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
            except FloodWaitError as e:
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
                        await asyncio.sleep(15)
                    continue
                logger.warning("⚠️ 批量拉取消息失败（%s 条段）: %s", len(chunk), e)
                break
    return out


_dst_cache = {}   # dst_chat_id -> 解析实体缓存（同目标群只 get_entity 一次，避免每次相册刷屏+重复网络请求）


async def _send_album(client, group_msgs, dst_chat_id, caption=None, relay=False, cfg=None):
    """媒体组相册发送：同一 grouped_id 的多条媒体 → send_file(album=True) 合成一条相册。
    失败自动回退逐条单发（保证不丢）；relay=True 时回退走"下载后上传"（来源群禁止转发兜底）。
    返回 (ok, sent_msgs)：sent_msgs 为目标群收到的消息列表。
    [FIX-20261024-D-12] cfg 参数保留（调用方传但函数内暂未使用，预留后续按 cfg 差异化相册行为）。"""
    media_list = [m.media for m in group_msgs if m and m.media]
    if not media_list:
        return False, []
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
            return True, [m for m in sent if m]
        return True, ([sent] if sent else [])
    except FloodWaitError as e:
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
        for m in group_msgs:
            if not m or not m.media:
                continue
            try:
                sm = await _send_media_relay(client, dst_chat_id, m, relay=relay)
                ok += 1
                if sm:
                    sent_msgs.append(sm)
            except Exception as e2:
                logger.warning("⚠️ 相册回退单发失败 msg=%s: %s", m.id, e2)
        return ok > 0, sent_msgs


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
    except FloodWaitError as e:
        await asyncio.sleep(min(int(getattr(e, "seconds", 30) or 30), 300))
    except Exception as e:
        logger.warning("⚠️ 推广插入失败: %s", e)


async def _run_items(manager, client, task, cfg, items, album_mode=True, full_total=None, base_files=0):
    """逐条/聚合执行重发（含限流/推广插入/进度/停止检查/失败自动重试+最后统一重试）。
    album_mode=True：同一媒体组聚合为相册发送（勾选集合内聚合）；False：逐条单发（原行为）。"""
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
            pdb.update_task_progress(task["id"], result="正在扫描目标群已有文件（最近 %s 条）..." % _lim)
            await ensure_dst_index(client, dst, limit=_lim)
        except Exception as e:
            logger.warning("⚠️ 目标群索引准备失败（继续按原逻辑发送）: %s", e)
    total = full_total if full_total is not None else len(items)
    sent = processed = failed = skipped = 0
    sent_files = base_files   # 续传时从已转文件数起步，显示连续（聚合相册按组内文件数累计）
    stop = False

    pdb.update_task_progress(task["id"], total=total, result="已加载 %s 条" % total)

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
        """样式B：拉取进度 + 转发进度 两行分开（
 分隔，html 用 pre-line 换行）"""
        pdb.update_task_progress(
            task["id"], processed=processed, success=sent, success_files=sent_files,
            failed=failed, skipped=skipped, result=(pull_text + "\n" + fwd_text),
        )

    async def _send_one_unit(u, send_by="user"):
        """发送一个单元（u 为 list=相册组 / Message/int=单条）。
        返回 (result, sent_msgs, reason)；result: ok/fail/skip/net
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
                ok, sent_msgs = await _send_album(client, u, dst, caption, relay=bool((cfg or {}).get("relay_download")), cfg=cfg)
                if ok:
                    return "ok", sent_msgs, ""
                return "fail", [], "相册发送失败"
            else:
                # [FIX-20261024-D-07] u 已是 Message 对象时直接用，避免重复 _get_messages 多一轮往返
                if hasattr(u, "media"):
                    m = u
                    msg_id = m.id
                else:
                    msg_id = u if isinstance(u, int) else getattr(u, "id", None)
                    m = await _get_messages(client, src, ids=msg_id)
                if not m:
                    return "skip", [], "消息不存在/已删除"
                if not m.media:
                    return "skip", [], "无媒体（消息无附件）"
                caption = _build_caption(m, (cfg or {}).get("caption_mode"), (cfg or {}).get("custom_text"), bool((cfg or {}).get("tag")), bool((cfg or {}).get("filename")), [m.id] if m else None) if cfg else None
                if send_by == "bot":
                    bot = _get_bot(manager)
                    if bot is None:
                        logger.warning("⚠️ 选 bot 发送但无 bot 实例，回落 user 发送 msg=%s", msg_id)
                    else:
                        ok, bot_msg = await _send_via_bot(bot, client, m, dst, caption=caption or None)
                        if ok and bot_msg is not None:
                            return "ok", [bot_msg], ""
                        if not ok:
                            # bot 发送失败 → 回落 user（保证不丢）
                            sent_msg = await _send_media_relay(client, dst, m, caption=caption or None, relay=bool((cfg or {}).get("relay_download")))
                            return ("ok", [sent_msg], "") if sent_msg else ("fail", [], "bot与user均发送失败")
                sent_msg = await _send_media_relay(client, dst, m, caption=caption or None, relay=bool((cfg or {}).get("relay_download")))
                if sent_msg:
                    return "ok", [sent_msg], ""
                return "fail", [], "发送返回为空"
        except FloodWaitError as e:
            await asyncio.sleep(min(int(getattr(e, "seconds", 30) or 30), 300))
            return "fail", [], "触发频率限制(FloodWait)"
        except Exception as e:
            if _is_network_error(e):
                return "net", [], "网络错误"
            if isinstance(u, list):
                logger.error("❌ 相册转发失败（%s 条）: %s", len(u), e)
            else:
                logger.error("❌ 重发失败 msg=%s: %s", u if isinstance(u, int) else getattr(u, "id", None), e)
            return "fail", [], "发送异常: %s" % (str(e)[:60])

    async def _retry_unit(unit):
        """重试一个失败单元（重新拉取后发送）。unit: {'type':'album','mids':[...]} 或 {'type':'single','mid':int}
        返回 (result, sent_msgs, reason)"""
        try:
            if unit["type"] == "album":
                mids = unit.get("mids") or []
                msgs = await _fetch_msgs_batch(client, src, mids, task_id=task["id"])
                u = [msgs[mm] for mm in mids if msgs.get(mm)]
                if not u:
                    return "skip", [], "相册消息不存在/已删除"
                return await _send_one_unit(u, send_by="user")
            else:
                mid = unit.get("mid")
                return await _send_one_unit(mid, send_by=send_by)
        except FloodWaitError as e:
            await asyncio.sleep(min(int(getattr(e, "seconds", 30) or 30), 300))
            return "fail", [], "触发频率限制(FloodWait)"
        except Exception as e:
            if _is_network_error(e):
                return "net", [], "网络错误"
            logger.error("❌ 重试失败 unit=%s: %s", unit.get("mid") or unit.get("mids"), e)
            return "fail", [], "重试异常: %s" % (str(e)[:60])

    async def _apply_ok(u, sent_msgs):
        """发送成功后的统计与记录（不重复加 processed，由调用处统一管理）"""
        nonlocal sent, sent_files
        sent += 1
        if isinstance(u, list):
            sent_files += len(u)
        else:
            sent_files += 1
        # 文件ID去重标记：cfg 开启跳过重复时，记录本次已转文件（防自动监听/后续整群重复）
        try:
            if cfg and int(cfg.get("skip_dup") or 0):
                if isinstance(u, list):
                    for mm in u:
                        dd = _msg_doc_id(mm)
                        if dd is not None:
                            pdb.mark_dup(cfg["id"], src, dd)
                else:
                    mm = u if not isinstance(u, int) else None
                    if mm is None:
                        mm = await _get_messages(client, src, ids=(u if isinstance(u, int) else getattr(u, "id", None)))
                    dd = _msg_doc_id(mm)
                    if dd is not None:
                        pdb.mark_dup(cfg["id"], src, dd)
        except Exception as e:
            logger.warning("⚠️ 记录跳过重复失败: %s", e)
        # 🆕 目标群索引：无论规则是否开 skip_dup，都把"实际已进目标群"的文件登记下来（带真实 msg_id）
        try:
            mark_dst_index(dst, u, sent_msgs)
        except Exception as e:
            logger.warning("⚠️ 登记目标群索引失败: %s", e)
        if sent_msgs:
            if isinstance(u, list):
                for m, sm in zip(u, sent_msgs):
                    rec.append((src, m.id, dst, _dst_msg_id(sm), "file"))
            else:
                mid0 = u if isinstance(u, int) else getattr(u, "id", None)
                rec.append((src, mid0, dst, _dst_msg_id(sent_msgs[0]), "file"))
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
        # 拉取进度（样式B第一行）：本次任务口径（拉取只发生在本次）
        _progress(
            "本次任务 拉取进度：已拉取 %d/%d 条（跳过 %s，失败 %s）" % (batch_processed, batch_total, skipped, failed),
            "总计 转发进度：已转发 %s 次 / %s 个文件" % (sent, sent_files),
        )
        # 立即发送这一批
        for u in units:
            # 停止检查（每 CHECK_EVERY 条）
            if processed % CHECK_EVERY == 0:
                cur = pdb.get_task(task["id"])
                if cur and cur["status"] == 4:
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
                        processed += 1
                        # [FIX-20261115-SF] 整单元被剔除：相册也逐成员落明细（原来只记纯单条）
                        _sf_unit(u, "skip", "目标群已存在(同文件)", dst_chat_id=dst)
                        if processed % PROGRESS_EVERY == 0:
                            _progress(
                                "拉取进度：已拉取 %d/%d 条（跳过 %s，失败 %s）" % (batch_processed, batch_total, skipped, failed),
                                "转发进度：已转发 %s/%s 个文件（%s 次）" % (sent_files, total, sent),
                            )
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

            result, sent_msgs, reason = await _send_one_unit(u, send_by=send_by)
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
                await _apply_ok(u, sent_msgs)
                processed += 1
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
                        if cur and cur["status"] == 4:
                            _stopped = True
                            break
                    if _stopped:
                        stop = True
                        break
                    batch_count = 0
                    batch_target = _random.randint(batch_min, batch_max)
                    pdb.update_task_progress(task["id"], processed=processed, success=sent, success_files=sent_files,
                                             result="休息结束，继续转发（下一批 %s 条）..." % batch_target)
            elif result == "skip":
                skipped += 1
                processed += 1
                # [FIX-20261115-SF] 相册也逐成员落明细（原来"相册 skip 无意义"直接丢弃）
                _sf_unit(u, "skip", reason, dst_chat_id=dst)
            else:  # fail → 重试1次
                mids = [m.id for m in u if m] if isinstance(u, list) else [u if isinstance(u, int) else getattr(u, "id", None)]
                unit = {"type": "album" if isinstance(u, list) else "single",
                        "mids": mids if isinstance(u, list) else None,
                        "mid": mids[0] if not isinstance(u, list) else None}
                rr, rms, rr_reason = await _retry_unit(unit)
                if rr == "net":
                    on_network_error()
                    await _wait_for_network(task["id"])
                    continue
                if rr == "ok":
                    # 重试成功：重建单元用于记录
                    if isinstance(u, list):
                        _apply_u = u  # 原单元可用（媒体还在）
                        await _apply_ok(_apply_u, rms)
                    else:
                        await _apply_ok(u, rms)
                    processed += 1
                elif rr == "skip":
                    skipped += 1
                    processed += 1
                    _sf_unit(u, "skip", rr_reason or "重试时无媒体/已删除", dst_chat_id=dst)
                else:
                    failed += 1
                    processed += 1
                    # 记录失败明细（当场+收尾重试都失败，才记为最终失败）；相册逐成员记
                    _sf_unit(u, "fail", rr_reason or reason or "发送失败", dst_chat_id=dst)
                    failed_units.append(unit)

            # 进度回写（每 PROGRESS_EVERY 条）
            if processed % PROGRESS_EVERY == 0:
                _flush_rec()
                _flush_sf()   # [FIX-20261115-SF] 边跑边落库，运行中详情页也能看到（原来只在收尾写）
                _progress(
                    "拉取进度：已拉取 %d/%d 条（跳过 %s，失败 %s）" % (batch_processed, batch_total, skipped, failed),
                    "转发进度：已转发 %s/%s 个文件（%s 次）" % (sent_files, total, sent),
                )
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
            rr, rms, rr_reason = await _retry_unit(fu)
            if rr == "net":
                on_network_error()
                await _wait_for_network(task["id"])
                continue
            if rr == "ok":
                retried_ok += 1
                failed -= 1
                sent += 1
                if fu["type"] == "album":
                    sent_files += len(fu.get("mids") or [])
                    if rms:
                        for mm, sm in zip(fu.get("mids") or [], rms):
                            rec.append((src, mm, dst, sm.id, "file"))
                    # [FIX-20261115-SF] 相册补发成功也要清掉每个成员的失败明细
                    for mm in (fu.get("mids") or []):
                        pdb.remove_skip_fail(task["id"], mm, kind="fail")
                else:
                    sent_files += 1
                    if rms:
                        rec.append((src, fu["mid"], dst, rms[0].id, "file"))
                    # 重试成功 → 移除该条失败明细
                    if fu.get("mid") is not None:
                        pdb.remove_skip_fail(task["id"], fu["mid"], kind="fail")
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
        pdb.update_task_progress(
            task["id"], status=4, processed=processed, success=sent, success_files=sent_files, failed=failed, skipped=skipped,
            result="已停止：转发文件 %s/%s（跳过 %s，失败 %s），转发%s次" % (sent_files, total, skipped, failed, sent),
        )
    else:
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

    pdb.update_task_progress(task_id, status=1, result="准备中")

    # 手动勾选清单（msg_ids 非空）优先；否则按执行模式取（A/B 直接从 MTProto 拉，C 从缓存）
    exec_mode = (task.get("exec_mode") or "A").upper()
    if (task.get("msg_ids") or "").strip():
        items = [{"msg_id": int(x.strip())} for x in str(task["msg_ids"]).split(",") if x.strip().isdigit()]
        if not items:
            pdb.update_task_progress(task_id, status=3, error="勾选的 msg_ids 为空")
            return
    elif exec_mode in ("A", "B"):
        items = await _iter_cond_media(client, task["src_chat_id"], task.get("filters") or "all")
        if not items:
            pdb.update_task_progress(
                task_id, status=2, total=0,
                result="来源群无匹配的媒体（按当前类型筛选无命中）",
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

    # 动作=download：仅下载到下载目录，不转发不插推广
    action = (task.get("action") or "forward").lower()
    if action == "download":
        await _run_cond_download(client, task["src_chat_id"], [it["msg_id"] for it in items], task_id)
        return

    # 断点续传：若该任务已有成功发送记录，剔除已转的 src_msg_id，从断点继续，不重复转发
    full_total = None      # 全量总条数（续传时不缩成剩余，进度显示连续）
    base_files = 0         # 已转文件数（续传时作为 sent_files 起点，显示从断点继续）
    try:
        done_ids = {s.get("src_msg_id") for s in pdb.get_sends_by_task(task_id) if s.get("src_msg_id") is not None}
        if done_ids:
            _before = len(items)
            items = [it for it in items if it["msg_id"] not in done_ids]
            full_total = _before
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
    try:
        await _run_items(manager, client, task, cfg, items, album_mode=bool(album_mode), full_total=full_total, base_files=base_files)
    except Exception as e:
        logger.error("❌ 推广任务 #%s 执行异常: %s", task_id, e)
        pdb.update_task_progress(task_id, status=3, error=str(e))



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
        except FloodWaitError as e:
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