# openbot\core\media_scanner.py
"""
【core 扫描底层】全项目唯一的"消息遍历 + 媒体提取"能力（插件只依赖本模块，不互相依赖）。

职责：
  - iter_media_messages: 极薄的 iter_messages 封装（限速可选、服务器端媒体过滤可选），
    返回原始消息对象流——上层（下载引擎/群文件扫描）保持自己的业务判断不变。
  - extract_media_info: 从消息提取结构化媒体信息
    （media_id / file_name / file_size / kind），供清单类扫描直接使用。

为什么用服务器过滤（media_filter）：
  Telegram 服务器端索引了每个会话的媒体消息，支持"只返回文件/图片消息"的过滤
  （InputMessagesFilterDocument / InputMessagesFilterPhotos）。
  全量 iter_messages 会把群里每条纯文本也拉下来；带过滤只拉媒体消息，
  扫同一群可快几十倍，FloodWait 风险大幅下降。

边界：
  - 本模块不做业务：不判断"是否下载"、不写 group_files、不建任务。
  - "扫描即下载"（downloader 插件的任务扫描）与"扫描出清单"（look 插件的
    群文件查看）各自在上层完成。
"""
import asyncio
import logging
import os

from telethon import types
from telethon.tl.functions.messages import SearchRequest
from telethon.tl.types import (
    InputMessagesFilterDocument, InputMessagesFilterPhotos,
    InputMessagesFilterVideo, InputMessagesFilterMusic,
    InputMessagesFilterGif, InputMessagesFilterVoice,
    InputMessagesFilterRoundVideo,
)

from core import media_cache
from core.client_ops import global_read_lock, get_entity as _locked_get_entity, READ_TIMEOUT
from core.database import _extract_media_id, DATA_DIR

logger = logging.getLogger(__name__)


def _load_scan_speed_cfg():
    """读取 data/scan_speed.json（web 保存的可写扫描限速配置），缺失/异常返回空 dict"""
    try:
        import json
        p = os.path.join(DATA_DIR, "scan_speed.json")
        if os.path.exists(p):
            with open(p, "r", encoding="utf-8") as f:
                d = json.load(f)
                return d if isinstance(d, dict) else {}
    except Exception:
        pass
    return {}


def _get_log_every():
    """进度日志刷新频率：每扫 N 条刷一行日志（web 扫描速度面板 log_every 可调，默认 500）"""
    try:
        d = _load_scan_speed_cfg()
        v = d.get("log_every")
        if v:
            v = int(v)
            if 10 <= v <= 100000:
                return v
    except Exception:
        pass
    return 500


def _cfg_num(raw, cast, lo, hi, fallback):
    """把 web 写入的限速配置安全转成数值：空/非法/NaN 一律退回 fallback，并夹在 [lo, hi]。
    [FIX-20261213-A2] 扫描参数来自 scan_speed.json，属外部可写文件，必须做类型+范围校验，
    否则一个 "abc" 或 -5 就能让扫描要么崩要么变成不停转的忙等。"""
    try:
        if raw is None or raw == "":
            return fallback
        v = cast(raw)
        if v != v:  # NaN
            return fallback
        return max(lo, min(hi, v))
    except (TypeError, ValueError):
        return fallback


# 上一次实际生效的扫描限速（仅用于"有效值变化时打一行日志"，不参与判定）
_last_scan_rate = None

# ===================== 全局扫描串行锁（热重载保留） =====================
# 同一时刻只允许一个 iter_messages 扫描流在跑（可重入：scan_chat_to_cache
# 内部调 iter_media_messages 不锁死）。gfiles 网页扫描、downloader 任务扫描
# 全部共用此锁，避免并发遍历同一连接触发 FloodWait / 重复扫描。
if "scan_lock" not in globals():
    scan_lock = asyncio.Lock()
    _scan_owner = None   # 当前持有锁的 task
    _scan_depth = 0      # 重入深度（最外层释放才真正放锁）


async def _scan_acquire():
    """获取扫描锁（可重入）：同一 task 重复进入只加深，不等锁。"""
    global _scan_owner, _scan_depth
    me = asyncio.current_task()
    if _scan_owner is not me:
        await scan_lock.acquire()
        _scan_owner = me
    _scan_depth += 1


def _scan_release():
    """释放扫描锁（与 _scan_acquire 成对）。深度归零才真正释放。"""
    global _scan_owner, _scan_depth
    _scan_depth -= 1
    if _scan_depth <= 0:
        _scan_depth = 0
        _scan_owner = None
        try:
            scan_lock.release()
        except RuntimeError:
            pass

# ===================== 扫描限速配置（.env 可调，默认值与历史行为一致） =====================
# 每扫 DL_SCAN_RATE_EVERY 条消息停顿 DL_SCAN_RATE_SLEEP 秒（防 FloodWait）
DL_SCAN_RATE_EVERY = int(os.getenv("DL_SCAN_RATE_EVERY", "20"))
DL_SCAN_RATE_SLEEP = float(os.getenv("DL_SCAN_RATE_SLEEP", "0.3"))
# 每扫 DL_SCAN_HEAVY_EVERY 条消息加重停顿 DL_SCAN_HEAVY_SLEEP 秒（长扫描用）
DL_SCAN_HEAVY_EVERY = int(os.getenv("DL_SCAN_HEAVY_EVERY", "100"))
DL_SCAN_HEAVY_SLEEP = float(os.getenv("DL_SCAN_HEAVY_SLEEP", "2.0"))

# 预置过滤器选择
FILTER_ALL = None                # 不过滤（遍历全部消息）
FILTER_FILES = InputMessagesFilterDocument()  # 只拉文档（视频/文件/音频）
FILTER_PHOTOS = InputMessagesFilterPhotos()   # 只拉图片
FILTER_VIDEO = InputMessagesFilterVideo()     # 只拉视频
FILTER_AUDIO = InputMessagesFilterMusic()     # 只拉音频/音乐
FILTER_GIF = InputMessagesFilterGif()         # 只拉动图(GIF)
FILTER_VOICE = InputMessagesFilterVoice()     # 只拉语音消息
FILTER_ROUND = InputMessagesFilterRoundVideo()  # 只拉圆视频(视频笔记)

# Telegram 全部媒体分类过滤器（互斥、物理完整；按序探测后只遍历有内容的分类）
MEDIA_FILTERS_ALL = [
    FILTER_PHOTOS, FILTER_VIDEO, FILTER_GIF,
    FILTER_AUDIO, FILTER_VOICE, FILTER_ROUND, FILTER_FILES,
]


async def count_media_messages(client, entity, media_filter):
    """服务器返回匹配媒体消息的【总数】（messages.Search 的 count 字段）。

    用途：扫描进度百分比基准。只发一次 limit=1 的 Search 请求，
    响应自带 count=总匹配数（比全量遍历快得多）。
    失败时返回 None（上层降级为只显示绝对数，不显示百分比）。
    """
    try:
        async with global_read_lock:
            # 断网时裸 Search 可能挂起不抛错 → 永久占全局读锁 → 全 bot 读操作卡死；
            # 包 wait_for 超时（client_ops.READ_TIMEOUT），超时按网络错误由上层重试
            r = await asyncio.wait_for(client(SearchRequest(
                peer=entity, q="", filter=media_filter,
                min_date=None, max_date=None,
                offset_id=0, add_offset=0, limit=1,
                max_id=0, min_id=0, hash=0,
            )), timeout=READ_TIMEOUT)
        return getattr(r, "count", None)
    except Exception as e:
        logger.warning(f"⚠️ 获取媒体总数失败（进度百分比降级为绝对数）: {e}")
        return None


async def count_media_by_category(client, entity):
    """一次获取该群的图片/视频/音频/文件分类数量（4次 count 请求，不遍历消息）。

    对应手机端"图片 1,234 / 视频 567"的聚合值，扫描前即可显示。
    返回 {"photo": N, "video": N, "audio": N, "file": N}，失败的项为 0。
    """
    result = {"photo": 0, "video": 0, "audio": 0, "file": 0}
    # 图片
    c = await count_media_messages(client, entity, FILTER_PHOTOS)
    if c is not None: result["photo"] = c
    await asyncio.sleep(0.5)
    # 视频
    c = await count_media_messages(client, entity, FILTER_VIDEO)
    if c is not None: result["video"] = c
    await asyncio.sleep(0.5)
    # 音频
    c = await count_media_messages(client, entity, FILTER_AUDIO)
    if c is not None: result["audio"] = c
    await asyncio.sleep(0.5)
    # 文档总数（含视频+音频+文件），文件数 = 文档 - 视频 - 音频
    c = await count_media_messages(client, entity, FILTER_FILES)
    if c is not None:
        result["file"] = max(0, c - result["video"] - result["audio"])
    return result


async def iter_media_messages(client, entity, *, wait_time=None, limit=None, offset_id=None,
                          min_id=None, max_id=None, search=None,
                          media_filter=FILTER_ALL, offset_date=None):
    """遍历对话消息（可选限速/断点/筛选/服务器媒体过滤），yield 原始 Message 对象。

    参数与 client.iter_messages 对齐（limit/offset_id/min_id/max_id/search/offset_date），
    media_filter 传 FILTER_FILES / FILTER_PHOTOS 时服务器只返回对应媒体消息。
    额外提供 wait_time：每 DL_SCAN_RATE_EVERY 条停 rate_sleep 秒（默认读 .env 的
    DL_SCAN_RATE_SLEEP，运行中优先读 data/scan_speed.json，改完下一页即生效），避免长时间扫描触发 FloodWait。
    断点续扫：传 offset_id=上次扫到的最大消息ID。
    """
    if wait_time is None:
        # 运行时动态读 .env（保存配置后新扫描立即生效，无需重启）
        wait_time = float(os.getenv("DL_SCAN_RATE_SLEEP", DL_SCAN_RATE_SLEEP))
    kwargs = {}
    if limit is not None:
        kwargs["limit"] = limit
    if offset_id is not None:
        kwargs["offset_id"] = offset_id
    if min_id is not None:
        kwargs["min_id"] = min_id
    if max_id is not None:
        kwargs["max_id"] = max_id
    if search is not None:
        kwargs["search"] = search
    if offset_date is not None:
        kwargs["offset_date"] = offset_date
    if media_filter is not None:
        kwargs["filter"] = media_filter

    count = 0
    got = 0
    # 全局扫描串行锁：整个遍历流持有（调用方 break / 提前关闭生成器时 finally 释放）
    await _scan_acquire()
    try:
        # 手动分页（每页 100 条）：每次分页往返持全局读锁，与下载取消息(get_messages)
        # 共用同一把锁 → 扫描与下载并发读同一 MTProto 连接也不会 readexactly 撞车
        PAGE = int(os.getenv("SCAN_PAGE", "100"))
        cur_offset = offset_id
        env_every = int(os.getenv("DL_SCAN_RATE_EVERY", DL_SCAN_RATE_EVERY))
        env_heavy_every = int(os.getenv("DL_SCAN_HEAVY_EVERY", DL_SCAN_HEAVY_EVERY))
        while True:
            # 每页刷新一次限速参数：优先 data/scan_speed.json（web 可写配置），兜底 .env/os.environ
            # [FIX-20261213-A2] 原来这里算出 rate_sleep 却在下面用 wait_time（入口只取一次 .env），
            #   导致"网页改限速对运行中的扫描永不生效"。现在循环内统一用 rate_sleep，
            #   wait_time 只作为入口兜底；越界/非法值由 _cfg_num 兜住并退回默认。
            _sp = _load_scan_speed_cfg()
            _src = "scan_speed.json" if _sp else ".env"
            rate_every = _cfg_num(_sp.get("rate_every"), int, 1, 100000, env_every)
            rate_sleep = _cfg_num(_sp.get("rate_sleep"), float, 0.0, 30.0, wait_time)
            heavy_on = bool(_sp["heavy_on"]) if ("heavy_on" in _sp and _sp["heavy_on"] is not None) else (os.getenv("DL_SCAN_HEAVY_ON", "1") != "0")
            heavy_every = _cfg_num(_sp.get("heavy_every"), int, 1, 100000, env_heavy_every)
            heavy_sleep = _cfg_num(_sp.get("heavy_sleep"), float, 0.0, 60.0,
                                   float(os.getenv("DL_SCAN_HEAVY_SLEEP", DL_SCAN_HEAVY_SLEEP)))
            global _last_scan_rate
            _rk = (rate_every, round(rate_sleep, 3), heavy_on, heavy_every, round(heavy_sleep, 3))
            if _rk != _last_scan_rate:
                _last_scan_rate = _rk
                logger.info(
                    f"[SCAN] scan_rate_applied every={rate_every} sleep={rate_sleep} "
                    f"heavy_on={heavy_on} heavy_every={heavy_every} heavy_sleep={heavy_sleep} source={_src}"
                )
            if limit is not None and got >= limit:
                break
            page_limit = PAGE if limit is None else min(PAGE, limit - got)
            pkwargs = {"limit": page_limit}
            if cur_offset is not None:
                pkwargs["offset_id"] = cur_offset
            if min_id is not None:
                pkwargs["min_id"] = min_id
            if max_id is not None:
                pkwargs["max_id"] = max_id
            if search is not None:
                pkwargs["search"] = search
            if offset_date is not None and cur_offset is None:
                pkwargs["offset_date"] = offset_date
            if media_filter is not None:
                pkwargs["filter"] = media_filter
            async with global_read_lock:
                # 同上：扫描分页挂起保护（断网时超时释放读锁，交回上层网络重试）
                # 改为 4.0 原生 client.get_messages（去掉 client_ops 双重锁/双重超时，扫描不排队）
                page = await asyncio.wait_for(
                    client.get_messages(entity, **pkwargs), timeout=READ_TIMEOUT)
            if not page:
                break
            for m in page:
                if limit is not None and got >= limit:
                    break
                yield m
                got += 1
                count += 1
                if rate_sleep and rate_every and count % rate_every == 0:
                    await asyncio.sleep(rate_sleep)
                # 长扫描加重停顿（全量/大批量时进一步压低频率，防会话限流）
                if heavy_on and heavy_every and count % heavy_every == 0:
                    await asyncio.sleep(heavy_sleep)
            cur_offset = page[-1].id
            if len(page) < page_limit:
                break
    finally:
        _scan_release()


def _extract_hashtags(text):
    """从消息文本提取 #标签（支持中文/英文/数字/下划线），空格拼接返回"""
    if not text:
        return ""
    try:
        import re
        tags = re.findall(r"#([^\s#]+)", text)
        return " ".join(t for t in tags if t)
    except Exception:
        return ""


def extract_media_info(msg):
    """从消息提取结构化媒体信息；非媒体消息返回 None。

    返回 dict:
      media_id   Telegram 全局唯一 ID（document.id / photo.id，跨群不变）
      file_name  原始文件名（文档类取 DocumentAttributeFilename，否则用消息ID）
      file_size  字节数
      kind       'video' / 'photo' / 'audio' / 'document'
    """
    if not msg or not msg.media:
        return None
    media = msg.media
    hashtag = _extract_hashtags(getattr(msg, "message", None) or "")

    # 文档类（视频/文件/音频）
    if isinstance(media, types.MessageMediaDocument) and media.document:
        doc = media.document
        fname = f"{msg.id}"
        for attr in getattr(doc, "attributes", []):
            if isinstance(attr, types.DocumentAttributeFilename):
                fname = attr.file_name
                break
        mime = doc.mime_type or ""
        if mime.startswith("video/"):
            kind = "video"
        elif mime.startswith("audio/"):
            kind = "audio"
        elif mime.startswith("image/"):
            kind = "photo"
        else:
            kind = "document"
        return {
            "media_id": _extract_media_id(media),
            "file_name": fname,
            "file_size": doc.size or 0,
            "kind": kind,
            "hashtag": hashtag,
        }

    # 图片类
    if isinstance(media, types.MessageMediaPhoto) and media.photo:
        return {
            "media_id": _extract_media_id(media),
            "file_name": f"photo_{msg.id}.jpg",
            "file_size": getattr(media.photo, "size", 0) or 0,
            "kind": "photo",
            "hashtag": hashtag,
        }

    return None


# ===================== 扫描并写入共享缓存（look / downloader 共用） =====================
async def scan_chat_to_cache(client, chat_id, chat_name, *, mode="incremental",
                              source="扫描", scan_style="unfiltered",
                              progress_callback=None,
                              search=None, limit=None, max_id=None,
                              offset_date=None, to_date=None, explicit_min_id=None,
                              force_full=False):
    """扫描群/频道的全部媒体文件，写入 core/media_cache 共享缓存，返回文件总数。

    参数:
      client            Telethon client（已连接）
      chat_id           对话 ID（整数）
      chat_name         对话名（用于日志和缓存记录）
      mode              "incremental"=从上次最大msg_id继续（默认）；"full"=清空旧缓存全量重扫
      source            写入缓存的 source 字段（如"群文件查询"/"/dl命令"）
      scan_style        "unfiltered"=不过滤全遍历（默认，最稳：单遍遍历全部消息，
                        图/视/音/文一个循环全识别，不存在过滤器失效漏扫）；
                        "filtered"=服务器分类过滤（快路径：文档一遍+图片一遍，
                        收藏夹文档过滤器失效时自动回退 视频+音频+图片 分类扫描）
      progress_callback 可选回调 fn(scanned_count, total_count, identified_count)
                        用于 look 更新 web 进度 / downloader 更新任务状态
      search/limit/max_id/offset_date/to_date
                        筛选透传（/dl 命令的 latest:/关键字/日期/min/max id 筛选）：
                        search=iter_messages 关键字；limit=最多扫 N 条；
                        max_id/offset_date 透传 iter_messages；
                        to_date=只扫到该日期为止（遍历中到点即停）。
                        不传则与历史行为完全一致。
      explicit_min_id   显式指定起始消息ID（覆盖增量断点；/dl min_id:N 用）
      force_full         强制全量重扫：为 True 时（手动"重新扫描"）无条件清空旧缓存从头重扫，
                         **不走断点续扫**（避免"重新扫描"被续扫劫持成不清空续扫）。
                         续扫仅在 force_full=False 时由 full 模式自动触发。

    完整性策略：默认 unfiltered 全遍历（物理上不会漏）；filtered 留给对速度敏感的调用方。
    """
    
    await _scan_acquire()
    try:
        media_cache.init_db()

        # 1. 验证可访问（带全局读锁）
        try:
            entity = await _locked_get_entity(client, chat_id)
        except Exception as e:
            raise RuntimeError(f"无法访问该对话（可能不在群内或被移出）: {e}")

        # 2. 确定扫描起点
        min_id = None
        existing_count = 0
        if mode == "incremental":
            # 完整性标记：上次扫描未完整扫到底（中断/旧缓存无标记）→ 强制全量重扫，
            # 防止断点停在中间导致旧文件永久缺失
            if media_cache.get_scan_complete(chat_id) != 1:
                logger.info(f"📈 增量扫描: {chat_name}({chat_id}) 上次扫描不完整，转为全量重扫")
                mode = "full"
            else:
                max_mid = media_cache.get_max_msg_id(chat_id)
                if max_mid > 0:
                    min_id = max_mid
                    existing_count = media_cache.count_files(chat_id)
                    logger.info(f"📈 增量扫描: {chat_name}({chat_id}) 从 msg_id>{min_id} 开始（已有 {existing_count} 条）")
                else:
                    logger.info(f"📈 增量扫描: {chat_name}({chat_id}) 无历史数据，按全量处理")
                    mode = "full"

        if mode == "full":
            # 全量断点续扫：仅当非手动强制(force_full=False)且上次未完整扫到底(scan_complete=0)
            # 且已有缓存、且无显式筛选时，不清空缓存，从已入库最旧 msg_id 继续往旧扫。
            # 手动"重新扫描"(force_full=True)则无条件清空重扫，绝不被续扫劫持。
            # 有显式筛选(/dl latest/min/max/search/日期)则退化为全新全量，避免游标与筛选混淆。
            resume = (not force_full
                      and media_cache.get_scan_complete(chat_id) == 0
                      and media_cache.get_min_msg_id(chat_id) > 0
                      and max_id is None and search is None and limit is None
                      and to_date is None and offset_date is None and explicit_min_id is None)
            if resume:
                last_min = media_cache.get_min_msg_id(chat_id)
                max_id = last_min
                existing_count = media_cache.count_files(chat_id)
                logger.info(f"🔄 全量续扫: {chat_name}({chat_id}) 上次未完成，从 msg_id<{last_min} 继续（已有 {existing_count} 条）")
            else:
                media_cache.clear_chat(chat_id)
                media_cache.set_scan_complete(chat_id, 0)  # 扫描中标记为不完整（中断后下次自动全量/续扫）
                logger.info(f"🔄 全量扫描: {chat_name}({chat_id}) 已清空旧缓存")

        # 2.5 用户显式指定起点时优先（/dl min_id:N）
        if explicit_min_id is not None:
            min_id = explicit_min_id

        # 3. 按 scan_style 分派
        if scan_style == "filtered":
            return await _scan_chat_filtered(
                client, entity, chat_id, chat_name,
                mode=mode, source=source, min_id=min_id, existing_count=existing_count,
                progress_callback=progress_callback,
                search=search, limit=limit, max_id=max_id,
                offset_date=offset_date, to_date=to_date,
            )
        return await _scan_chat_unfiltered(
            client, entity, chat_id, chat_name,
            mode=mode, source=source, min_id=min_id, existing_count=existing_count,
            progress_callback=progress_callback,
            search=search, limit=limit, max_id=max_id,
            offset_date=offset_date, to_date=to_date,
        )


    finally:
        _scan_release()

async def _scan_chat_unfiltered(client, entity, chat_id, chat_name, *, mode, source, min_id, existing_count,
                              progress_callback, search=None, limit=None, max_id=None,
                              offset_date=None, to_date=None):
    """不过滤全遍历：单遍遍历对话全部消息，extract_media_info 识别图/视/音/文入库（最稳，默认）。"""
    # 进度基准：四类 count 聚合加总（仅用于百分比显示，不影响扫描本身）
    counts = await count_media_by_category(client, entity)
    total = counts["photo"] + counts["video"] + counts["audio"] + counts["file"]
    if total > 0:
        logger.info(f"📊 {chat_name}({chat_id}) 服务器识别 {total} 条媒体（图{counts['photo']} 视{counts['video']} 音{counts['audio']} 文{counts['file']}）")

    BATCH = int(os.getenv("SCAN_BATCH", "500"))
    LOG_EVERY = _get_log_every()
    count = 0          # 本次识别到的文件数
    scanned = 0        # 本次拉取的消息数（含纯文本）
    batch_records = []
    # [FIX-20261213-S1] 截断标记：带 limit 或被截止日期提前打断时，本次并没有扫到底，
    # 不能置 scan_complete=1，否则下次增量只扫 msg_id>max，中间整段永久缺档。
    truncated = False

    async for msg in iter_media_messages(
        client, entity, min_id=min_id, max_id=max_id,
        search=search, limit=limit, offset_date=offset_date,
    ):
        # to: 日期筛选：从新往旧遍历，遇到比截止日期更旧的消息即停
        if to_date is not None and getattr(msg, "date", None) is not None and msg.date < to_date:
            logger.info(f"⏹ 扫描到截止日期 {to_date.date()}，提前停止")
            truncated = True
            break
        scanned += 1
        if scanned % LOG_EVERY == 0:
            pct = min(round(count * 100 / total), 100) if total else 0
            logger.info(f"⏳ 扫描中: {chat_name} 已拉取 {scanned}，识别 {count} 个文件 ({pct}%)")
            if progress_callback:
                try:
                    progress_callback(scanned, total, count)
                except Exception:
                    pass
        info = extract_media_info(msg)
        if info is None:
            continue
        batch_records.append({
            "chat_id": chat_id,
            "chat_name": chat_name or "",
            "msg_id": msg.id,
            "file_name": info["file_name"],
            "document_id": info["media_id"] or "",
            "file_size": info["file_size"],
            "source": source,
            "media_type": info["kind"],
            "hashtag": info.get("hashtag", "") or "",
            "grouped_id": getattr(msg, "grouped_id", None) or 0,
        })
        count += 1
        # 分批写入
        if len(batch_records) >= BATCH:
            media_cache.add_files(batch_records)
            batch_records = []

    # 写入剩余
    if batch_records:
        media_cache.add_files(batch_records)

    total_count = existing_count + count
    # [FIX-20261213-S1] limit 截断 = 没扫到底，同样不能记成"完整"
    if limit is not None and scanned >= int(limit):
        truncated = True
    if truncated:
        logger.info(f"⚠️ 扫描未到底（limit/日期截断）: {chat_name}({chat_id}) 新增 {count}，标记为不完整，下次将续扫/全量")
    logger.info(f"✅ 扫描完成: {chat_name}({chat_id}) mode={mode} 新增 {count}，共 {total_count} 个文件")
    media_cache.set_scan_complete(chat_id, 0 if truncated else 1)
    if progress_callback:
        try:
            progress_callback(scanned, total, count)
        except Exception:
            pass
    return total_count


async def _scan_chat_filtered(client, entity, chat_id, chat_name, *, mode, source, min_id, existing_count,
                             progress_callback, search=None, limit=None, max_id=None,
                             offset_date=None, to_date=None):
    """服务器分类过滤分遍扫描（scan_style="filtered"，物理完整）：
    按 Telegram 全部媒体分类过滤器（图片/视频/GIF/音频/语音/圆视频/文档）逐类探测，
    只遍历有内容的分类；add_files 以 (chat_id,msg_id) 主键去重，分类间无重复、无遗漏。
    ⚠️ 为什么不用无过滤全遍历：Telegram 对超大对话的全部消息搜索历史索引不全，
    实测稳定漏消息（收藏夹 2.4 万媒体漏 1345 条）；而媒体分类过滤器走完整索引，一条不漏。
    """
    # 3. 探测各分类服务器总数（进度基准 + 决定遍历哪些分类）
    total = 0
    active_filters = []
    for f in MEDIA_FILTERS_ALL:
        try:
            c = await count_media_messages(client, entity, f) or 0
        except Exception:
            c = 0
        # ⚠️ 不按 count 过滤：实测 FilterGif 的 count 探测返回 0 但遍历能拉到内容，
        #    因此全部过滤器都遍历（空分类仅多 1 次请求即返回），确保物理完整。
        active_filters.append((f, c))
        total += c
    if total > 0:
        detail = " + ".join(f"{c}" for _, c in active_filters)
        logger.info(f"📊 {chat_name}({chat_id}) 服务器识别 {total} 条媒体（分遍: {detail}）")
    else:
        logger.warning(f"⚠️ {chat_name}({chat_id}) 服务器未识别到任何媒体，跳过")
        return existing_count if mode == "incremental" else 0

    # 4. 分遍扫描（只遍历有内容的分类，主键去重）
    BATCH = int(os.getenv("SCAN_BATCH", "500"))
    LOG_EVERY = _get_log_every()
    count = 0          # 本次识别到的文件数
    scanned = 0        # 本次拉取的消息数
    no_media = 0       # 源频道不可用（无媒体空壳，如被移出群后转发的占位）条数
    batch_records = []
    invalid_msg_ids = []   # 空壳消息 msg_id 列表（有消息ID、无媒体，入库供“状态=失效”显示）
    # [FIX-20261213-S1] 同 unfiltered：limit/日期截断时不能标"完整"
    truncated = False

    for media_filter, _ in active_filters:
        async for msg in iter_media_messages(
            client, entity, media_filter=media_filter, min_id=min_id, max_id=max_id,
            search=search, limit=limit, offset_date=offset_date,
        ):
            # to: 日期筛选：从新往旧遍历，遇到比截止日期更旧的消息即停
            if to_date is not None and getattr(msg, "date", None) is not None and msg.date < to_date:
                truncated = True
                break
            scanned += 1
            if scanned % LOG_EVERY == 0:
                pct = round(count * 100 / total) if total else 0
                logger.info(f"⏳ 扫描中: {chat_name} 已拉取 {scanned}，识别 {count} 个文件 ({pct}%)")
                if progress_callback:
                    try:
                        progress_callback(scanned, total, count)
                    except Exception:
                        pass
            info = extract_media_info(msg)
            if info is None:
                # 媒体过滤器返回但无 media 内容 = 源频道不可用的空壳占位消息：
                # 无文件 id/文件名/大小，仅消息 ID 可识别。计数 no_media 供对账显示
                # （总数 = 入库 + 不可用），同时记录 msg_id 入库标记 invalid（状态列显示“失效”）
                no_media += 1
                invalid_msg_ids.append(msg.id)
                if len(invalid_msg_ids) >= BATCH:
                    try:
                        media_cache.add_invalid_files(chat_id, chat_name, invalid_msg_ids)
                    except Exception as e:
                        logger.warning(f"⚠️ 写入失效消息失败: {e}")
                    invalid_msg_ids = []
                continue
            batch_records.append({
                "chat_id": chat_id,
                "chat_name": chat_name or "",
                "msg_id": msg.id,
                "file_name": info["file_name"],
                "document_id": info["media_id"] or "",
                "file_size": info["file_size"],
                "source": source,
                "media_type": info["kind"],
                "hashtag": info.get("hashtag", "") or "",
                "grouped_id": getattr(msg, "grouped_id", None) or 0,
            })
            count += 1
            # 分批写入
            if len(batch_records) >= BATCH:
                media_cache.add_files(batch_records)
                batch_records = []

    # 写入剩余
    if batch_records:
        media_cache.add_files(batch_records)
    if invalid_msg_ids:
        try:
            media_cache.add_invalid_files(chat_id, chat_name, invalid_msg_ids)
        except Exception as e:
            logger.warning(f"⚠️ 写入失效消息失败: {e}")

    total_count = existing_count + count
    # 全量扫描时把源频道不可用数写入 group_stats（no_media 为全程累计值；增量只扫新增，不覆盖）
    if mode == "full":
        try:
            media_cache.update_group_unavailable(chat_id, no_media)
        except Exception as e:
            logger.warning(f"⚠️ 更新不可用统计失败: {e}")
        if no_media:
            logger.info(f"ℹ️ {chat_name}({chat_id}) 源频道不可用 {no_media} 条（无媒体内容，已标记失效）")
    # [FIX-20261213-S1] filtered 的 limit 是"每个分类各 limit"，只要带了 limit 就不能保证扫到底
    if limit is not None:
        truncated = True
    if truncated:
        logger.info(f"⚠️ 扫描未到底（limit/日期截断）: {chat_name}({chat_id}) 新增 {count}，标记为不完整")
    logger.info(f"✅ 扫描完成: {chat_name}({chat_id}) mode={mode} 新增 {count}，共 {total_count} 个文件")
    media_cache.set_scan_complete(chat_id, 0 if truncated else 1)
    if progress_callback:
        try:
            progress_callback(scanned, total, count)
        except Exception:
            pass
    return total_count
