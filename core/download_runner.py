#openbot\core\download_runner.py
"""
下载任务执行引擎（系统层）

职责：把"任务怎么跑"统一实现——扫描 → 下载 → 保持监听状态。
任何插件（downloader / 收藏夹监听 / 群监听）只要调 start_run_job 就能启动一个下载任务，
不需要 import 任何 features 插件（插件只依赖 core）。

从 features/downloader/mt_downloader.py 迁入（纯搬移，逻辑不变）：
  parse_filters / parse_link / run_job / start_run_job
"""
import os
import asyncio
import logging

from core.database import (
    DOWNLOAD_DIR, JOB_CANCELLED, JOB_DOWNLOADING, JOB_LISTENING, JOB_PAUSED,
    JOB_DONE, JOB_SCANNING, JOB_WAIT_DL, TASK_DONE, TASK_DOWNLOADING, TASK_DUP_SKIP,
    TASK_PENDING, _db_conn, add_tasks_batch, get_job, get_pending_tasks,
    is_media_downloaded, update_job_status, update_job_scan_progress,
    write_db_async,
)
from core.download_engine import (
    _download_pending_tasks, _is_network_error,
    _wait_for_network, active_run_jobs, _running_jobs,
)
from core.client_ops import READ_TIMEOUT

logger = logging.getLogger(__name__)


def _update_scan_progress(jid, scanned, total, identified):
    """扫描进度回调 → 写 jobs 表（低频：media_scanner 每 50 条回调一次）"""
    try:
        update_job_scan_progress(jid, scanned, total, identified)
    except Exception as e:
        logger.warning(f"⚠️ 任务 #{jid} 扫描进度写入失败: {e}")


# ===================== 下载配置（.env 可调，默认值与历史行为一致） =====================
# 扫描停止阈值：连续 N 条已下载的媒体即停止增量扫描


# ===================== 筛选参数解析 =====================
def parse_filters(args):
    """
    解析筛选参数，返回 iter_messages 的 kwargs、描述 和 to_date
    支持：all、关键字、latest:N、from:日期、to:日期、min_id:N、max_id:N
    可组合使用
    """
    if not args:
        return {}, "全部", None

    kwargs = {}
    desc_parts = []
    search_terms = []
    to_date = None

    for arg in args:
        arg_lower = arg.lower()
        if arg_lower == "all":
            desc_parts.append("全部")
        elif arg_lower.startswith("latest:"):
            try:
                n = int(arg.split(":")[1])
                kwargs["limit"] = n
                desc_parts.append(f"最新{n}条")
            except Exception as e: logger.debug(f"参数解析忽略: {arg!r} ({e})")
        elif arg_lower.startswith("from:"):
            date_str = arg.split(":", 1)[1]
            try:
                from datetime import datetime as dt, timezone
                # [FIX-20261024-B-02] strptime 返回 naive datetime，telethon msg.date 是 aware(UTC)，
                # 直接比较会 TypeError；统一补 tzinfo=timezone.utc
                offset_date = dt.strptime(date_str, "%Y-%m-%d").replace(tzinfo=timezone.utc)
                kwargs["offset_date"] = offset_date
                desc_parts.append(f"从{date_str}")
            except Exception as e: logger.debug(f"参数解析忽略: {arg!r} ({e})")
        elif arg_lower.startswith("to:"):
            # 真正解析 to 日期，供 run_job 扫描循环过滤（此前仅显示不生效）
            date_str = arg.split(":", 1)[1]
            try:
                from datetime import datetime as dt, timezone
                # [FIX-20261024-B-02] 同上补 UTC 时区
                to_date = dt.strptime(date_str, "%Y-%m-%d").replace(tzinfo=timezone.utc)
                desc_parts.append(f"到{date_str}")
            except Exception as e: logger.debug(f"参数解析忽略: {arg!r} ({e})")
        elif arg_lower.startswith("min_id:"):
            try:
                kwargs["min_id"] = int(arg.split(":")[1])
                desc_parts.append(f"min_id={kwargs['min_id']}")
            except Exception as e: logger.debug(f"参数解析忽略: {arg!r} ({e})")
        elif arg_lower.startswith("max_id:"):
            try:
                kwargs["max_id"] = int(arg.split(":")[1])
                desc_parts.append(f"max_id={kwargs['max_id']}")
            except Exception as e: logger.debug(f"参数解析忽略: {arg!r} ({e})")
        elif arg_lower in ("video", "photo"):
            # ★ 类型筛选：不作为搜索关键词（否则 Telegram 全文搜索 "video" 返回 0 条，
            #   扫描结果为空）。类型过滤由 run_job 按 tag 在登记阶段处理
            desc_parts.append("视频" if arg_lower == "video" else "图片")
        else:
            search_terms.append(arg)

    if search_terms:
        kwargs["search"] = " ".join(search_terms)
        desc_parts.append(f"关键字:{kwargs['search']}")

    desc = ", ".join(desc_parts) if desc_parts else "全部"
    return kwargs, desc, to_date


# ===================== 链接解析 =====================
def normalize_target(target, url=""):
    """[FIX-20261212-R7] 把 t.me 链接解析出来的 target 补成实体 ID。

    t.me/c/1234567890/123 是私有频道链接，正则只能抓到裸 ID（1234567890），
    Telethon 的 get_entity 需要 -1001234567890；不补就报"找不到实体"。
    其它形式（@username / 已带 -100 的 ID / 邀请链接）原样返回。
    """
    s = str(target or "").strip()
    if not s:
        return s
    if s.startswith("-100") and s[4:].isdigit():
        return s
    if s.isdigit() and len(s) > 5 and "/c/" in (url or ""):
        return "-100" + s
    return s


def parse_link(link):
    # 去掉查询参数（Telegram 分享单条消息时带 ?single 等无害参数）
    link = link.split('?')[0].rstrip('/')
    # ★ [FIX-20261213-B1] 纯数字群/频道 ID（-100xxxxxxxxxx）直接转 int：
    #   原实现把它当字符串交给 get_entity，必然 "Cannot find any entity" → 任务暂停 0/0。
    #   转 int 后 Telethon 走 session 实体缓存，下载链接不必非用 t.me/c 形式。
    if link.strip().lstrip('-').isdigit():
        return int(link.strip())
    # 邀请链接：原样返回（get_entity 可直接解析）
    if "/+" in link or "joinchat" in link:
        return link
    parts = link.split('/')
    # 频道链接 t.me/c/1234567890/123 → 取频道ID（-100 前缀）
    if 't.me/c/' in link:
        for p in parts:
            if p.isdigit() and len(p) > 5:
                return int("-100" + p)
    # 群链接 t.me/username 或 t.me/username/123（后段是消息ID）
    # → 从后往前取第一个非数字段（群用户名），消息ID不是实体
    for p in reversed(parts):
        if p and not p.isdigit():
            return p
    return parts[-1] if parts else link


# ===================== 任务执行引擎 =====================

def try_claim_run(jid):
    """原子认领：同事件循环内查与加之间无 await，已运行返回 False。"""
    if jid in _running_jobs:
        return False
    _running_jobs.add(jid)
    return True


def release_run(jid):
    _running_jobs.discard(jid)

def start_run_job(manager, jid):
    """启动 run_job 任务并追踪，用于停机时取消
    防重入：任务已在运行则忽略重复启动（网络恢复续跑/命令重复触发安全）"""
    if not try_claim_run(jid):
        logger.warning(f"🔄 任务 #{jid} 已在运行，忽略重复启动")
        return None
    async def _wrapper():
        try:
            await run_job(manager, jid)
        except Exception as e:
            # ★ 防裸崩：run_job 异常必须回收，否则任务状态卡死在扫描/下载中
            logger.error(f"❌ 任务 #{jid} 执行异常: {e}")
            try:
                cur = get_job(jid)
                if cur and cur["status"] not in (JOB_PAUSED, JOB_CANCELLED):
                    remaining = get_pending_tasks(jid)
                    if not remaining:
                        update_job_status(jid, JOB_DONE)
                    else:
                        update_job_status(jid, JOB_WAIT_DL)
            except Exception:
                pass
        finally:
            active_run_jobs.discard(asyncio.current_task())
            _running_jobs.discard(jid)
    task = asyncio.create_task(_wrapper())
    active_run_jobs.add(task)
    return task


async def run_job(manager, jid):
    """执行任务：扫描 → 下载，支持暂停检查"""
    job = get_job(jid)
    if not job: return

    # 重置上次中断时停留在"下载中"状态的文件为"待下载"
    # 程序重启意味着之前的下载都中断了，需要重新下载
    conn = _db_conn()
    conn.execute("UPDATE tasks SET status = ? WHERE jid = ? AND status = ?", (TASK_PENDING, jid, TASK_DOWNLOADING))
    conn.commit()
    conn.close()

    client = manager.mtproto_client.client
    bot = manager.bot_app.bot
    user_chat_id = job["user_chat_id"]

    # 确定 entity（saved 收藏夹监听已随 saved_mgr 插件删除，不再支持）
    if job["type"] == "watch":
        # 群/频道监听任务：纯监听（只注册监听，不扫描历史、不下载存量）
        # 勾选监听 = 只自动下载该群以后的新文件；历史文件由扫描/手动下载负责
        update_job_status(jid, JOB_LISTENING)
        from core import watch_monitor as _wm
        try:
            await _wm.register_watch_by_job(manager, jid)
        except Exception as e:
            try:
                await bot.send_message(user_chat_id, f"❌ 任务 #{jid} 监听注册失败: {e}")
            except Exception as _e:
                logger.warning(f"📨 任务 #{jid} 监听失败通知发送失败: {_e}")
            update_job_status(jid, JOB_PAUSED)
        return
    elif job["type"] == "auto" or job["type"] == "web":
        # 自动下载 / Web下载：文件已预先登记（带 document_id），不需要扫描，直接下载
        update_job_status(jid, JOB_DOWNLOADING)
        await _download_pending_tasks(manager, jid, bypass_lock=True)
        return
    elif job["tag"] and job["tag"].startswith("ids:"):
        # ★ 指定ID任务兜底：不按全量扫描（单条链接变全量 = 真实环境复现 Bug）
        #   正常由 download_by_ids 处理（命令创建后直接调用、resume_jobs 识别 ids: 前缀转发）；
        #   这里兜底：已登记的消息继续下载，未登记的不重扫
        #   ⚠ 修复：若一条都没登记（取消息阶段失败）且从未成功下载过 → 不静默判"已完成"
        _conn = _db_conn()
        try:
            _any_done = _conn.execute(
                "SELECT COUNT(*) FROM tasks WHERE jid=? AND status=?", (jid, TASK_DONE)
            ).fetchone()[0]
        finally:
            _conn.close()
        _any_pending = get_pending_tasks(jid)
        if not _any_pending and not _any_done:
            logger.warning(f"任务 #{jid} (ids:) 无任何已登记/已下载文件，可能取消息阶段失败，转待下载并提示")
            update_job_status(jid, JOB_WAIT_DL)
            try:
                await bot.send_message(user_chat_id,
                    f"⚠️ 任务 #{jid}（指定ID下载）没有任何可下载的文件：\n"
                    f"可能是链接失效、消息已删除或无权限。请删除该任务后重新创建。")
            except Exception as _e:
                logger.warning(f"📨 任务 #{jid} ids空任务提示发送失败: {_e}")
            return
        logger.warning(f"任务 #{jid} 是指定ID任务(tag=ids:)，跳过全量扫描，继续下载已登记文件")
        update_job_status(jid, JOB_WAIT_DL)
        await _download_pending_tasks(manager, jid, bypass_lock=True)
        return
    else:
        entity_key = parse_link(job["source"])

    # 解析筛选参数
    filter_args = job["tag"].split() if job["tag"] and job["tag"] != "all" else []
    iter_kwargs, filter_desc, to_date = parse_filters(filter_args)

    update_job_status(jid, JOB_SCANNING)

    try:
        # 断网时 get_entity 可能挂起不抛错 → 包超时（超时按网络错误走下方恢复分支）
        ent = await asyncio.wait_for(client.get_entity(entity_key), timeout=READ_TIMEOUT)
    except Exception as e:
        try:
            await bot.send_message(user_chat_id, f"❌ 任务 #{jid} 获取实体失败: {e}")
        except Exception as _e:
            logger.warning(f"📨 任务 #{jid} 实体失败通知发送失败: {_e}")
        if not _is_network_error(e):
            update_job_status(jid, JOB_PAUSED)
            return
        # ★ 断网：等待恢复后重试获取实体（不暂停，恢复后扫描下载自动继续）
        logger.info(f"⏳ 任务 #{jid} 获取实体遇网络错误，等待恢复后重试...")
        if not await _wait_for_network(jid):
            # 网络等待超时 → 转待下载（网络恢复后 monitor 自动续跑，用户零干预）
            update_job_status(jid, JOB_WAIT_DL)
            return
        try:
            ent = await asyncio.wait_for(client.get_entity(entity_key), timeout=READ_TIMEOUT)
        except Exception as e2:
            # ★ 重试仍失败（网络未恢复或实体暂不可达）：转待下载，
            #   网络恢复后 monitor 自动续跑，用户零干预（不再需手动 /dl_continue）
            logger.error(f"任务 #{jid} 重试获取实体失败: {e2}")
            update_job_status(jid, JOB_WAIT_DL)
            return

    chat_name = getattr(ent, 'title', None) or getattr(ent, 'first_name', None) or '收藏夹'
    # 统一用完整 peer id（超级群/频道带 -100 前缀），与 dialog_sync / web 扫描一致，
    # 否则 group_files 与 dialogs 的 chat_id 对不上，群文件页匹配不到 /dl 扫描的文件
    try:
        from telethon.utils import get_peer_id as _gpid
        chat_id = _gpid(ent)
    except Exception:
        chat_id = int(getattr(ent, 'id'))

    # ===== 扫描阶段：走 core 共享扫描缓存（look 和 downloader 共用，不重复扫） =====
    # 1. 全量重扫（/dl 必须完整：增量断点可能因上次中断停在中间，导致旧文件永久缺失；
    #    下载靠全局去重(media_id)防重复，全量重扫只重建文件清单）
    from core.media_scanner import scan_chat_to_cache
    from core import media_cache
    SCAN_NET_RETRY = int(os.getenv("DL_SCAN_NET_RETRY", "5"))
    total_in_cache = None
    for _attempt in range(1, SCAN_NET_RETRY + 1):
        try:
            total_in_cache = await scan_chat_to_cache(
                client, chat_id, chat_name,
                mode="full", source="/dl命令",
                search=iter_kwargs.get("search"),
                limit=iter_kwargs.get("limit"),
                max_id=iter_kwargs.get("max_id"),
                offset_date=iter_kwargs.get("offset_date"),
                to_date=to_date,
                explicit_min_id=iter_kwargs.get("min_id"),
                # 扫描进度实时写 jobs 表（/dls 显示"扫描中 X/Y"）
                progress_callback=lambda scanned, total, identified:
                    _update_scan_progress(jid, scanned, total, identified),
            )
            break
        except Exception as e:
            logger.error(f"任务 #{jid} core扫描异常: {e}")
            try:
                await bot.send_message(user_chat_id, f"❌ 任务 #{jid} 扫描失败: {e}")
            except Exception as _e:
                logger.warning(f"📨 任务 #{jid} 扫描失败通知发送失败: {_e}")
            if not _is_network_error(e):
                update_job_status(jid, JOB_PAUSED)
                return
            # ★ 断网：等待恢复后自动重试扫描（不暂停，恢复后继续），达到上限才转待下载
            logger.info(f"⏳ 任务 #{jid} 扫描遇网络错误({_attempt}/{SCAN_NET_RETRY})，等待恢复后重试...")
            if not await _wait_for_network(jid):
                # 网络等待超时 → 转待下载（网络恢复后 monitor 自动续跑，用户零干预）
                update_job_status(jid, JOB_WAIT_DL)
                return
    else:
        # 5 次重试均遇网络错误 → 转待下载（网络恢复后 monitor 自动续跑，不手动暂停）
        logger.warning(f"任务 #{jid} 扫描网络重试 {SCAN_NET_RETRY} 次均失败，转待下载等待网络恢复自动续跑")
        update_job_status(jid, JOB_WAIT_DL)
        return

    # 2. 从共享缓存读出该群全部文件
    cached_files = media_cache.get_files(chat_id)

    # 3. 按 tag 筛选（video/photo/all）
    # [2026-12-08] 类型词可与其他筛选组合（/dl 链接 latest:100 video），
    #   旧写法只认 tag == "video"，组合后永远匹配不上；改为逐 token 找类型词。
    #   ids:xxx 这类标签不含 video/photo，自然得到 None，行为不变。
    media_type = None
    for _tok in (job["tag"] or "").split():
        if _tok.lower() in ("video", "photo"):
            media_type = _tok.lower()
            break
    _VID_EXT = {".mp4", ".mkv", ".avi", ".mov", ".wmv", ".flv", ".webm", ".m4v", ".mpg", ".mpeg", ".3gp", ".ts", ".rmvb"}
    _IMG_EXT = {".jpg", ".jpeg", ".png", ".gif", ".webp", ".bmp", ".svg", ".heic", ".ico", ".tiff"}

    # ★ 修复：登记前先清理该 jid 旧的待下载/下载中/重复跳过记录（重跑重建清单，防 tasks 表按重跑次数膨胀）
    #   TASK_DONE 保留（已下载的不重下，靠全局去重保底）
    _clean = _db_conn()
    try:
        _clean.execute(
            "DELETE FROM tasks WHERE jid=? AND status IN (?, ?, ?)",
            (jid, TASK_PENDING, TASK_DOWNLOADING, TASK_DUP_SKIP),
        )
        _clean.commit()
    finally:
        _clean.close()

    added = 0
    _batch = []          # 批量登记缓冲（避免逐条写库阻塞事件循环）
    _BATCH_SIZE = 500
    for i, f in enumerate(cached_files, 1):
        fn = (f.get("file_name") or "").lower()
        dot = fn.rfind(".")
        ext = fn[dot:] if dot >= 0 else ""
        if media_type == "video" and ext not in _VID_EXT:
            continue
        if media_type == "photo" and ext not in _IMG_EXT:
            continue
        _batch.append({
            "msg_id": f["msg_id"], "chat_id": chat_id, "chat_name": chat_name,
            "file_name": f.get("file_name") or str(f["msg_id"]),
            "file_size": f.get("file_size") or 0,
            "document_id": f.get("document_id") or "",
            "source_id": str(chat_id),
        })
        added += 1
        if len(_batch) >= _BATCH_SIZE:
            await write_db_async(add_tasks_batch, jid, _batch)
            _batch = []
            # ★ 让出事件循环：批量写虽快，仍让出给命令响应（防假死）
            await asyncio.sleep(0.01)
    if _batch:
        await write_db_async(add_tasks_batch, jid, _batch)

    # 扫描完成通知
    # [FIX-20261024-B-12] 删除原 JOB_WAIT_DL 废写（下一行立即覆盖为 JOB_DOWNLOADING）
    try:
        await bot.send_message(
            user_chat_id,
            f"🔍 任务 #{jid} 扫描完成\n"
            f"缓存共 {total_in_cache} 个文件，符合条件 {added} 个，开始下载..."
        )
    except Exception as e:
        logger.warning(f"📨 任务 #{jid} 扫描完成通知发送失败: {e}")

    # 下载阶段（设置状态为下载中，然后下载）
    # ★ [FIX-20261213-B10] 扫描期间用户可能已 /dl_stop：stop 先把 job 置 PAUSED，扫描收尾
    #   原来无条件写 JOB_DOWNLOADING 把"已停止"覆盖回"下载中"→ 实际停不下来（任务照下、
    #   用户以为已停）。这里落库前再确认一次状态，已暂停/取消就留在待下载，等 /dl_continue。
    _cur = get_job(jid)
    if not _cur or _cur["status"] in (JOB_PAUSED, JOB_CANCELLED):
        logger.info(f"⏸ 任务 #{jid} 扫描完成时已暂停/取消，保留待下载任务，不进入下载阶段")
        return
    await write_db_async(update_job_status, jid, JOB_DOWNLOADING)
    await _download_pending_tasks(manager, jid, bypass_lock=True)


