#openbot\features\downloader\mt_downloader.py
"""
统一下载插件（业务层）：/dl 一次性下载命令
- 命令：/dl（类型词 video/photo 作为参数，例：/dl 链接 video）
- 任务管理命令 /dls /dl_stop /dl_continue /dl_no /dl_clear 已拆到 features/task_mgr
- 群/频道自动监听已下沉 core/watch_monitor（web 的 gfiles 使用，本插件不再含监听）
- 转发自动下载由 features/downloader/at_downloader 提供

底层一律来自 core（插件只依赖 core，不依赖其它插件）：
  core.database        数据库连接/主表/去重/format_size
  core.download_engine 网络管理/单文件下载/批量调度/停机清理
  core.media_scanner   消息遍历 + 媒体提取（iter_media_messages / extract_media_info）
  core.download_runner 任务执行引擎（run_job 扫描→下载）
  core.watch_monitor   群/频道监听核心
"""
import logging
import os
import asyncio
import re
from telegram import Update
from telegram.ext import ContextTypes, CommandHandler
from core.command_registry import register_handler
from core.utils import is_admin
from core.client_ops import READ_TIMEOUT
from core.download_engine import _running_jobs, download_pending_tasks as _download_pending_tasks
from telethon import types

# ★ 断点B修复：启动瞬间 MTProto 未就绪时，resume 不再直接丢监听——记录重试任务引用，
#   网络就绪后自动补恢复（否则巡检只覆盖 PENDING/WAIT_DL，LISTENING 监听会永久丢失）
_resume_retry_task = None

# ---- 底层：core（全项目唯一实现） ----
from core.database import (
    JOB_CANCELLED, JOB_DONE, JOB_DOWNLOADING, JOB_LISTENING, JOB_PAUSED,
    JOB_PENDING, JOB_SCANNING, JOB_WAIT_DL, TASK_DOWNLOADING,
    TASK_FAILED, TASK_PENDING, _db_conn, _extract_media_id, add_task,
    create_job, delete_job, find_active_job, get_job, get_job_stats,
    get_pending_tasks, init_db, list_jobs,
    status_text, update_job_status,
)

from core.download_engine import (
    active_resume_tasks, job_runtime, register_job_controller,
    register_resume_handler, shutdown_downloads,
)
# 统一取消息入口（带全局锁，避免并发读同一连接 → readexactly 撞车）
from core.client_ops import get_messages as _get_messages
# 群/频道监听核心（core 系统层；web 自动监听与任务恢复共用）
from core import watch_monitor as _wm

logger = logging.getLogger(__name__)

__MODULE_NAME__ = "统一下载插件(命令+监听)"



# 实时速度统计（内存，不持久化）
# 【S3热重载保护】以下所有模块级可变状态在 reload 时必须保留，
# 否则热重载(reload_plugins/add_plugin)会清空运行中的下载/监听任务状态



# 群/频道监听任务（支持多个同时监听，chat_id -> jid 映射）
# 【S3热重载保护】reload 时保留，避免监听关系丢失






# ===================== 3. 筛选参数解析 =====================
# parse_filters / parse_link / run_job / start_run_job
# 已下沉 core/download_runner.py（下载执行引擎统一下沉，插件不再自持）
from core.download_runner import parse_filters, parse_link, run_job, start_run_job, try_claim_run, release_run


# ===================== 5. 任务执行引擎 =====================
# run_job / start_run_job 已下沉 core/download_runner.py
# 任务执行引擎已全部下沉 core，本插件只负责命令入口与恢复调度（收藏夹监听插件 saved_mgr 已删除）


# ===================== 6. 启动恢复 =====================
async def resume_jobs(manager, include_downloading=True):
    """恢复未完成的任务（启动时 include_downloading=True 恢复下载中任务；
    网络巡检时 include_downloading=False 跳过下载中——download_engine 自己会续，避免 5 秒风暴）"""
    # 防重入：网络恢复事件可能被 monitor 周期重复触发，恢复过程本身耗时
    if getattr(manager, "_resume_running", False):
        return
    manager._resume_running = True
    try:
        await _resume_jobs_inner(manager, include_downloading=include_downloading)
    finally:
        manager._resume_running = False


async def _retry_resume_until_ready(manager):
    """断点B修复：MTProto 未就绪时，每 10 秒重试一次完整恢复（含 LISTENING 监听），
    最多 6 次（60 秒）；仍失败则放弃并提示手动恢复，避免无限后台风暴"""
    global _resume_retry_task
    try:
        for _ in range(6):
            await asyncio.sleep(int(os.getenv("DL_RESUME_RETRY_WAIT", "10")))
            try:
                if await manager.mtproto_client.ensure_ready():
                    await _resume_jobs_inner(manager, include_downloading=True)
                    logger.info("✅ MTProto 就绪，延迟恢复任务完成")
                    return
            except Exception as e:
                logger.warning(f"重试恢复任务失败: {e}")
        logger.error("❌ 多次重试后 MTProto 仍未就绪，放弃自动恢复监听（可手动 /dl_continue 或重启）")
    finally:
        _resume_retry_task = None


async def _resume_jobs_inner(manager, include_downloading=True):
    global _resume_retry_task
    from core.utils import create_task_safe
    if not manager.mtproto_client or not manager.mtproto_client.client:
        logger.warning("⚠️ MTProto 未就绪，跳过下载任务恢复")
        return
    if not await manager.mtproto_client.ensure_ready():
        logger.error("❌ 恢复任务时 MTProto 未就绪（未登录或连接失败），请先 /mtlogin")
        # ★ 断点B修复：未就绪不直接丢监听——调度有界延迟重试，网络就绪后自动补恢复监听任务，
        #   避免"启动瞬间未就绪 → 巡检(include_downloading=False)不覆盖LISTENING → 监听永久丢失"
        if _resume_retry_task is None or _resume_retry_task.done():
            _resume_retry_task = create_task_safe(_retry_resume_until_ready(manager))
            # [FIX-20261212-R6] 登记到热重载表：/reload_plugins 前统一取消，避免旧循环带着旧代码继续跑
            try:
                from core import reload_registry
                reload_registry.register_task("features.downloader.mt_downloader", _resume_retry_task)
            except Exception:
                pass
        return
    
    # 恢复进行中的任务
    # ★ 扫描中(JOB_SCANNING)跳过：任务正在扫描/获取消息（download_by_ids 或 run_job 已在跑），
    #   重复恢复会并发双跑导致"单条变全量"和事件循环阻塞（真实环境复现 Bug）
    # ★ 巡检（include_downloading=False）只恢复 PENDING/WAIT_DL（断网遗留的待下载文件）；
    #   下载中/监听中任务由各自协程持续运行，重复 resume 会每 5 秒风暴 + 双跑
    statuses = [JOB_PENDING, JOB_WAIT_DL]
    if include_downloading:
        statuses.extend([JOB_DOWNLOADING, JOB_LISTENING])
    for status in statuses:
        jobs = list_jobs(status_filter=status)
        for job in jobs:
            if status in (JOB_DOWNLOADING, JOB_WAIT_DL, JOB_PENDING):
                # ★ 进程刚启动（启动恢复 include_downloading=True），DB 里"下载中"的
                #   任务其下载协程已随旧进程消失：重置为待下载，由续下载逻辑重新拉起
                #   （否则这些文件永远卡在"下载中"，任务永不完成——进程重启卡死根因）
                #   "失败"文件一并重置重试：任务未结束（进行中状态），失败多为旧版
                #   FileMigrateError/网络瞬时 bug 遗留，新代码已修复可重下；任务结束后
                #   （DONE/PAUSED/CANCELLED）不再触碰，避免无限重试已确认失败的文件。
                conn = _db_conn()
                conn.execute(
                    "UPDATE tasks SET status=? WHERE jid=? AND status IN (?,?)",
                    (TASK_PENDING, job["jid"], TASK_DOWNLOADING, TASK_FAILED))
                conn.commit()
                conn.close()
            if job["type"] == "watch":
                # 群监听任务：纯监听（不扫描历史），延迟注册监听并标记监听中
                async def _restore_watch(jid=job["jid"]):
                    try:
                        await asyncio.sleep(int(os.getenv("WATCH_RESTORE_DELAY", "6")))  # 等连接稳定
                        await _wm.register_watch_by_job(manager, jid)
                        update_job_status(jid, JOB_LISTENING)
                        # ★ 补下长断网期间积压的待下载文件（文件级续传，不重扫历史）。
                        #   群监听新文件触发下载时若网络长断（>DL_NETWORK_MAX_WAIT），
                        #   文件会停在"待下载"；这里在网络恢复后自动补下，不丢文件。
                        remaining = get_pending_tasks(jid)
                        if remaining:
                            logger.info(f"📡 群监听任务 #{jid} 网络恢复补下 {len(remaining)} 个遗留文件")
                            await _download_pending_tasks(manager, jid)
                    except Exception as e:
                        # ★ 防裸崩：监听恢复失败标记暂停，不裸崩
                        logger.error(f"❌ 恢复群监听任务 #{jid} 失败: {e}")
                        update_job_status(jid, JOB_PAUSED)
                from core.utils import create_task_safe
                _want_task = create_task_safe(_restore_watch())
                try:
                    from core import reload_registry
                    reload_registry.register_task("features.downloader.mt_downloader", _want_task)
                except Exception:
                    pass
                logger.info(f"📡 恢复群监听任务 #{job['jid']}")
                continue  # 纯监听：不 run_job（不扫描历史）
            logger.info(f"🔄 恢复任务 #{job['jid']} (type={job['type']}, status={job['status']})")
            
            # 其余任务统一走 run_job（扫描→下载）
            async def _resume_job(jid=job["jid"]):
                try:
                    await asyncio.sleep(5)  # 等连接稳定
                    cur_job = get_job(jid)
                    if not cur_job:
                        return
                    # ★ 防并发：原子认领（查与加之间无 await），并登记到统一集合
                    if not try_claim_run(jid):
                        logger.info(f"任务 #{jid} 正在运行，resume 跳过（防并发双跑）")
                        return
                    # ★ 幂等：任务已登记过文件（total>0）→ 只续下载，不重扫/不重获取
                    stats = get_job_stats(jid)
                    if stats["total"] > 0:
                        if stats["pending"] > 0:
                            logger.info(f"任务 #{jid} 已登记 {stats['total']} 个，续下载剩余 {stats['pending']} 个")
                            # ★ 状态必须设为下载中（JOB_DOWNLOADING）：巡检 resume(include_downloading=False)
                            #   会跳过下载中任务；若设 WAIT_DL，巡检每 5 秒再启动一次下载 → 多跑
                            update_job_status(jid, JOB_DOWNLOADING)
                            # ★ 已持有任务认领（_running_jobs 即 download_engine 的下载锁）
                            #   内部必须 bypass_lock，否则被自己的锁挡住 → 任务卡在下载中不动
                            await _download_pending_tasks(manager, jid, bypass_lock=True)
                        elif stats["failed"] == 0:
                            update_job_status(jid, JOB_DONE)
                        else:
                            # ★ 终态收尾（H2修复）：pending==0 且 failed>0 → 任务结束（带失败计数），
                            #   不再停留在进行中让 5 秒巡检空转
                            update_job_status(jid, JOB_DONE)
                        return
                    if cur_job["tag"] and cur_job["tag"].startswith("ids:"):
                        # ★ 指定ID任务：不重扫全量（run_job 会把单条当全量扫），按 ID 获取消息并下载
                        try:
                            ids = parse_msg_ids(cur_job["tag"][4:])
                        except Exception:
                            ids = []
                        if ids:
                            await download_by_ids(manager, jid, cur_job["source"], ids)
                        else:
                            await run_job(manager, jid)
                    else:
                        await run_job(manager, jid)
                except Exception as e:
                    # ★ 防裸崩：恢复任务异常回收并救回状态，不裸崩
                    logger.error(f"❌ 恢复任务 #{jid} 执行异常: {e}")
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
                    release_run(jid)
                    active_resume_tasks.discard(asyncio.current_task())
            task = asyncio.create_task(_resume_job())
            active_resume_tasks.add(task)
    
    # 暂停的任务不自动恢复，等用户手动 /dl_continue

# ===================== 7. 工具函数 =====================
# ===================== 下载配置（.env 可调，默认值与历史行为一致） =====================
# 单次 /dl 指定ID模式的数量上限，防止超大区间撑爆内存 (Bug 3 修复)
DL_MAX_IDS = int(os.getenv("DL_MAX_IDS", "5000"))
MAX_IDS = DL_MAX_IDS  # 兼容旧引用
def parse_msg_ids(arg):
    """
    解析消息ID参数，支持：
    - 单个: 12345
    - 范围: 12345-12350
    - 多个: 12345,12346,12347
    - 混合: 12345,12350-12355,12360
    返回去重排序后的ID列表
    """
    if not arg: return []
    ids = set()
    for part in arg.split(','):
        part = part.strip()
        if not part: continue
        if '-' in part and not part.startswith('-'):
            try:
                start, end = part.split('-', 1)
                start, end = int(start.strip()), int(end.strip())
                r = range(min(start, end), max(start, end) + 1)
                # 安全加固：限制单次指定ID总数，防止超大区间(如 1-999999999)撑爆内存(DoS)
                if len(ids) + len(r) > MAX_IDS:
                    raise ValueError(f"❌ 指定ID数量超过上限 {MAX_IDS} 条，请分批下载")
                ids.update(r)
            except ValueError:
                raise
            except Exception as e: logger.debug(f"ID解析忽略: {part!r} ({e})")
        else:
            try:
                # 逗号分隔的单个 ID 同样受 MAX_IDS 限制，防止绕过范围模式上限
                if len(ids) >= MAX_IDS:
                    raise ValueError(f"❌ 指定ID数量超过上限 {MAX_IDS} 条，请分批下载")
                ids.add(int(part))
            except ValueError:
                raise
            except Exception as e: logger.debug(f"ID解析忽略: {part!r} ({e})")
    return sorted(ids)

# status_text / type_text / format_speed 已迁移至 core.database（任务管理插件与下载插件共用）


def _extract_msg_id_from_link(link):
    """从 t.me 链接中提取消息 ID（单条链接专用，防止 /dl 单条被误判为全频道扫描）
    - t.me/用户名/消息ID → 消息ID
    - t.me/c/频道ID/消息ID → 消息ID
    - t.me/用户名 或 t.me/c/频道ID → None（频道本体）
    - 邀请链接 / + 前缀 → None
    """
    try:
        clean = str(link).split('?')[0].rstrip('/')
        parts = [p for p in clean.split('/') if p]
        if 't.me' not in parts:
            return None
        idx = parts.index('t.me')
        # t.me 后必须还有段
        if idx + 1 >= len(parts):
            return None
        if parts[idx + 1] == 'c':
            # t.me/c/频道ID/消息ID（频道ID形式）
            if len(parts) >= idx + 4 and parts[idx + 3].isdigit():
                return parts[idx + 3]
        elif parts[idx + 1] not in ('s', '+', 'joinchat') and len(parts) >= idx + 3 and parts[idx + 2].isdigit():
            # t.me/用户名/消息ID（普通用户名形式）
            return parts[idx + 2]
        return None
    except Exception:
        return None


# ===================== 8. 命令处理器 =====================
async def handle_dl_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/dl [链接] [筛选变量/消息ID] - 新建频道下载任务
    支持搜刮模式和指定ID模式：
    - 搜刮: /dl 链接 latest:50 视频
    - 指定ID: /dl 链接 12345 | 12345-12350 | 12345,12346,12347
    """
    manager = getattr(handle_dl_command, "manager", None) or context.bot_data.get('manager')
    if not manager or not is_admin(update.effective_user.id, manager.config):
        return
    if not manager or not manager.mtproto_client:
        return await update.message.reply_text("❌ MTProto 未就绪")
    if not context.args:
        return await update.message.reply_text(
            "💡 <b>用法:</b> /dl [链接] [筛选变量/消息ID] [video|photo]\n"
            "━━━━━━━━━━━━━━━\n"
            "<b>搜刮模式:</b>\n"
            "  筛选变量: all / 关键字 / latest:N / from:日期 / to:日期 / min_id:N / max_id:N\n"
            "  类型词: video（只下视频）/ photo（只下图片），可与筛选变量组合\n"
            "  例: /dl 链接 latest:100 video  → 最新100条里只下视频\n"
            "  例: /dl me photo              → 收藏夹只下图片\n"
            "  例: /dl 链接 latest:50 视频    → 关键字筛选（老写法，仍支持）\n"
            "━━━━━━━━━━━━━━━\n"
            "<b>指定消息ID模式:</b>\n"
            "  单个: /dl 链接 12345\n"
            "  范围: /dl 链接 12345-12350\n"
            "  多个: /dl 链接 12345,12346,12347\n"
            "  混合: /dl 链接 12345,12350-12355,12360\n"
            "  （指定ID模式按消息原样下载，类型词不生效）",
            parse_mode="HTML"
        )
    
    # 链接可能被换行/空白拆开（Telegram 复制 URL 时常见 "/dl https://t.me/ ↵ chuangzao8886"），
    # 用正则跨空白还原完整链接，再剔除已并入链接的 token 得到剩余参数
    raw_text = (update.message.text or "").replace("\n", " ")
    m = re.search(r'(?:(?:https?://)?(?:www\.)?t\.me[/\s]+)([^\s]+)', raw_text)
    if m:
        link = "https://t.me/" + m.group(1).rstrip('/')
        consumed = {t for t in raw_text.split() if 't.me' in t or t == m.group(1) or t.rstrip('/') == 'https://t.me'}
        rest_args = [a for a in context.args if a not in consumed]
        second_arg = rest_args[0] if rest_args else ""
    else:
        link = context.args[0].strip()
        second_arg = context.args[1] if len(context.args) > 1 else ""
        rest_args = context.args[1:]
    
    # 判断是不是消息ID（纯数字、范围、逗号分隔，不含字母）
    msg_ids = []
    if second_arg and re.match(r'^[\d,\-\s]+$', second_arg):
        try:
            msg_ids = parse_msg_ids(second_arg)
        except ValueError as e:
            return await update.message.reply_text(str(e))
    
    if msg_ids:
        # ===== 指定ID下载模式 =====
        # ★ 任务层去重：同来源+同ID区间且未完成任务已存在 → 提示不重复创建
        _tag_ids = f"ids:{second_arg}"
        _dup = find_active_job(link, _tag_ids)
        if _dup:
            return await update.message.reply_html(
                f"⚠️ <b>相同任务已存在</b>\n"
                f"━━━━━━━━━━━━━━━\n"
                f"📋 任务编号: <code>#{_dup['jid']}</code>（{status_text(_dup['status'])}）\n"
                f"📁 来源: {link}\n"
                f"🔢 消息ID: {second_arg}\n"
                f"━━━━━━━━━━━━━━━\n"
                f"用 /dls #{_dup['jid']} 查看进度，/dl_stop #{_dup['jid']} 停止"
            )
        jid = create_job("channel", link, _tag_ids, update.effective_chat.id,
                         mode="ids", filter_text=second_arg)
        
        await update.message.reply_html(
            f"📥 <b>已创建指定ID下载任务</b>\n"
            f"━━━━━━━━━━━━━━━\n"
            f"📋 任务编号: <code>#{jid}</code>\n"
            f"📁 来源: {link}\n"
            f"🔢 消息ID: {second_arg}\n"
            f"📊 共 {len(msg_ids)} 条消息\n"
            f"━━━━━━━━━━━━━━━\n"
            f"用 /dls #{jid} 查看详情和下载速度"
        )
        
        if not await manager.mtproto_client.ensure_ready():
            return await update.message.reply_text("❌ MTProto 未就绪（未登录或连接失败），请先 /mtlogin")
        
        from core.utils import create_task_safe
        create_task_safe(download_by_ids(manager, jid, link, msg_ids))
    elif (link_msg_id := _extract_msg_id_from_link(link)) is not None:
        # ===== 单条链接模式：t.me/频道/消息ID（含 ?single）→ 只下载该条 =====
        # ★ 任务层去重：同链接（source 含消息ID天然唯一）且未完成任务已存在 → 提示
        _tag_single = f"ids:{link_msg_id}"
        _dup = find_active_job(link, _tag_single)
        if _dup:
            return await update.message.reply_html(
                f"⚠️ <b>相同任务已存在</b>\n"
                f"━━━━━━━━━━━━━━━\n"
                f"📋 任务编号: <code>#{_dup['jid']}</code>（{status_text(_dup['status'])}）\n"
                f"📁 来源: {link}\n"
                f"🔢 消息ID: {link_msg_id}\n"
                f"━━━━━━━━━━━━━━━\n"
                f"用 /dls #{_dup['jid']} 查看进度，/dl_stop #{_dup['jid']} 停止"
            )
        jid = create_job("channel", link, _tag_single, update.effective_chat.id,
                         mode="ids", filter_text=str(link_msg_id))
        
        await update.message.reply_html(
            f"📥 <b>已创建单条下载任务</b>\n"
            f"━━━━━━━━━━━━━━━\n"
            f"📋 任务编号: <code>#{jid}</code>\n"
            f"📁 来源: {link}\n"
            f"🔢 消息ID: {link_msg_id}\n"
            f"━━━━━━━━━━━━━━━\n"
            f"用 /dls #{jid} 查看详情和下载速度"
        )
        
        if not await manager.mtproto_client.ensure_ready():
            return await update.message.reply_text("❌ MTProto 未就绪（未登录或连接失败），请先 /mtlogin")
        
        from core.utils import create_task_safe
        create_task_safe(download_by_ids(manager, jid, link, [int(link_msg_id)]))
    else:
        # ===== 搜刮模式 =====
        filter_args = rest_args
        tag = " ".join(filter_args) if filter_args else "all"

        # ★ 任务层去重：同来源+同筛选且未完成任务已存在 → 提示不重复创建
        _dup = find_active_job(link, tag)
        if _dup:
            _, _dup_desc, _ = parse_filters(filter_args)
            return await update.message.reply_html(
                f"⚠️ <b>相同任务已存在</b>\n"
                f"━━━━━━━━━━━━━━━\n"
                f"📋 任务编号: <code>#{_dup['jid']}</code>（{status_text(_dup['status'])}）\n"
                f"📁 来源: {link}\n"
                f"🔍 筛选: {_dup_desc}\n"
                f"━━━━━━━━━━━━━━━\n"
                f"用 /dls #{_dup['jid']} 查看进度，/dl_stop #{_dup['jid']} 停止"
            )
        jid = create_job("channel", link, tag, update.effective_chat.id)
        
        _, filter_desc, _ = parse_filters(filter_args)
        await update.message.reply_html(
            f"📥 <b>已创建搜刮下载任务</b>\n"
            f"━━━━━━━━━━━━━━━\n"
            f"📋 任务编号: <code>#{jid}</code>\n"
            f"📁 来源: {link}\n"
            f"🔍 筛选: {filter_desc}\n"
            f"━━━━━━━━━━━━━━━\n"
            f"用 /dls #{jid} 查看详情和下载速度"
        )
        
        if not await manager.mtproto_client.ensure_ready():
            return await update.message.reply_text("❌ MTProto 未就绪（未登录或连接失败），请先 /mtlogin")
        
        start_run_job(manager, jid)

# [2026-12-14] /dl_video /dl_photo 别名已删除：正路统一为 /dl [链接] video|photo

async def download_by_ids(manager, jid, link, msg_ids):
    """指定ID下载（防并发包装）：同一任务只允许一个获取+下载循环
    （命令触发与网络巡检恢复并发时安全，防双跑同一文件）"""
    job = get_job(jid)
    if not job: return
    if jid in _running_jobs:
        logger.info(f"任务 #{jid} 正在运行，download_by_ids 跳过（防并发）")
        return
    _running_jobs.add(jid)
    try:
        await _download_by_ids_impl(manager, jid, link, msg_ids)
    finally:
        _running_jobs.discard(jid)


async def _download_by_ids_impl(manager, jid, link, msg_ids):
    """指定ID下载实现：获取消息（含相册展开）→ 下载
    ★ 相册展开：消息属于媒体组（grouped_id）时自动展开同组全部消息一起下载
    ★ 幂等：任务已登记过文件时不重复获取（防网络监控巡检反复调用导致任务膨胀/重复登记）
    """
    job = get_job(jid)
    if not job: return
    
    client = manager.mtproto_client.client
    bot = manager.bot_app.bot
    user_chat_id = job["user_chat_id"]
    
    # 重置中断的下载中文件
    conn = _db_conn()
    conn.execute("UPDATE tasks SET status = ? WHERE jid = ? AND status = ?", (TASK_PENDING, jid, TASK_DOWNLOADING))
    conn.commit()
    conn.close()
    
    # ★ 幂等：已登记过文件（上次获取过消息）→ 直接续下载，不重复获取（防膨胀/重复登记）
    stats0 = get_job_stats(jid)
    if stats0["total"] > 0:
        logger.info(f"任务 #{jid} 已登记 {stats0['total']} 个文件，幂等续下载（跳过重新获取）")
        update_job_status(jid, JOB_WAIT_DL)
        await _download_pending_tasks(manager, jid, bypass_lock=True)
        return
    
    update_job_status(jid, JOB_SCANNING)
    
    def _fmt_media(m):
        """提取文件名和大小"""
        fname = f"{m.id}"
        fsize = 0
        if hasattr(m.media, 'document') and m.media.document:
            fsize = m.media.document.size or 0
            for attr in m.media.document.attributes:
                if isinstance(attr, types.DocumentAttributeFilename):
                    fname = attr.file_name
        elif hasattr(m.media, 'photo') and m.media.photo:
            fname = f"photo_{m.id}.jpg"
        return fname, fsize
    
    try:
        entity_key = parse_link(link)
        ent = await asyncio.wait_for(client.get_entity(entity_key), timeout=READ_TIMEOUT)
        chat_name = getattr(ent, 'title', None) or getattr(ent, 'first_name', None) or '未知'
        
        # 批量获取消息（Telethon 支持 ids 传列表）
        messages = await _get_messages(client, ent, ids=msg_ids)
        
        found = 0
        album_ids = []  # (grouped_id, msg_id) 相册展开收集
        added = set()   # ★ H3修复：已登记的 msg_id 集合，防止相册展开重复登记同一消息
        for m in messages:
            if not m or not m.media: continue
            found += 1
            gid = getattr(m, 'grouped_id', None)
            if gid:
                album_ids.append((gid, m.id))
            file_name, file_size = _fmt_media(m)
            add_task(jid, m.id, ent.id, chat_name, file_name, file_size, _extract_media_id(m.media), str(ent.id))
            added.add(m.id)
        
        # ★ 相册展开：媒体组（grouped_id）自动获取同组全部消息一起下载
        if album_ids:
            seen_gid = set()
            for gid, mid in album_ids:
                if gid in seen_gid:
                    continue
                seen_gid.add(gid)
                try:
                    # 以该条为基准向前后各取 50 条，过滤同 grouped_id 的消息
                    before = await _get_messages(client, ent, limit=50, offset_id=mid, reverse=False)
                    after = await _get_messages(client, ent, limit=50, offset_id=mid, reverse=True)
                except Exception as e:
                    logger.warning(f"任务 #{jid} 相册展开获取失败: {e}")
                    continue
                for x in list(before) + list(after):
                    if not x or getattr(x, 'grouped_id', None) != gid or not x.media:
                        continue
                    # ★ H3修复：跳过已登记的 msg_id（相册成员常已在 msg_ids 里，避免重复登记）
                    if x.id in added:
                        continue
                    file_name, file_size = _fmt_media(x)
                    add_task(jid, x.id, ent.id, chat_name, file_name, file_size, _extract_media_id(x.media), str(ent.id))
                    added.add(x.id)
                    found += 1
        
        update_job_status(jid, JOB_WAIT_DL)
        await bot.send_message(
            user_chat_id,
            f"🔍 任务 #{jid} 消息获取完成\n"
            f"指定 {len(msg_ids)} 条ID，找到 {found} 个媒体文件（含相册展开），开始下载..."
        )
        
    except Exception as e:
        logger.error(f"任务 #{jid} 获取指定ID消息失败: {e}")
        try:
            await bot.send_message(user_chat_id, f"❌ 任务 #{jid} 获取消息失败: {e}")
        except Exception as _e:
            logger.warning(f"📨 任务 #{jid} 失败通知发送失败: {_e}")
        update_job_status(jid, JOB_PAUSED)
        return
    
    # 下载阶段
    await _download_pending_tasks(manager, jid, bypass_lock=True)


# ===================== 任务控制执行器（注册给 core 控制总线） =====================
# 任务管理插件（features/task_mgr）经 core.control_job 调到这里；
# 本执行器处理 channel/watch/auto/web 类型任务（saved 收藏夹监听已随 saved_mgr 插件删除，
# 遗留 saved 任务在 register 时自动清理）。
# 返回 (ok: bool, msg: str)，回复由任务管理插件负责。
async def _job_controller(manager, jid, action, update=None):
    """任务控制执行器：action ∈ stop / continue / delete（channel/watch/auto/web）。"""
    try:
        job = get_job(jid)
        if not job:
            return False, f"⚠️ 任务 #{jid} 不存在"

        if action == "stop":
            if job["type"] == "watch":
                # 群监听：移除监听映射（core/watch_monitor）
                _wm.unregister_watch_by_job(jid)
            update_job_status(jid, JOB_PAUSED)
            job_runtime.pop(jid, None)
            logger.info(f"⏸ 任务 #{jid} 已停止（用户命令）")
            return True, f"⏸ 任务 #{jid} 已停止\n用 /dl_continue #{jid} 继续"

        elif action == "continue":
            if job["status"] == JOB_DONE:
                return False, f"⚠️ 任务 #{jid} 已完成，无需继续"
            if not manager or not manager.mtproto_client:
                return False, "❌ MTProto 未就绪"
            if not await manager.mtproto_client.ensure_ready():
                return False, "❌ MTProto 未就绪（未登录或连接失败），请先 /mtlogin"

            if job["type"] == "watch":
                # 群监听：纯监听（只恢复监听，不扫描历史）
                update_job_status(jid, JOB_LISTENING)
                async def _re_watch(jid=jid):
                    try:
                        await _wm.register_watch_by_job(manager, jid)
                    except Exception as e:
                        # ★ 防裸崩：恢复监听失败标记暂停，不裸崩
                        logger.error(f"❌ 恢复监听任务 #{jid} 失败: {e}")
                        update_job_status(jid, JOB_PAUSED)
                from core.utils import create_task_safe
                create_task_safe(_re_watch())
                logger.info(f"▶️ 任务 #{jid} 已恢复监听（用户命令）")
                return True, f"▶️ 任务 #{jid} 已恢复监听，该群新内容将自动下载"

            # ★ H1修复：指定ID任务（tag 以 ids: 开头）continue 必须走 download_by_ids 重新获取，
            #   不能走 start_run_job(run_job)（run_job 对 ids 任务只下已登记文件，不重新获取消息，
            #   若上次获取阶段失败 total=0，continue 后永远下不到东西——与 resume_jobs 路径保持一致）
            if job["tag"] and job["tag"].startswith("ids:"):
                update_job_status(jid, JOB_PENDING)
                try:
                    ids = parse_msg_ids(job["tag"][4:])
                except Exception:
                    ids = []
                if ids:
                    logger.info(f"▶️ 任务 #{jid} 已恢复，重新获取指定ID并下载（用户命令）")
                    await download_by_ids(manager, jid, job["source"], ids)
                    return True, f"▶️ 任务 #{jid} 已恢复，重新获取指定ID并下载..."
                # ids 解析失败则回退 run_job

            update_job_status(jid, JOB_PENDING)  # 设为待扫描，run_job 会从断点继续
            logger.info(f"▶️ 任务 #{jid} 已恢复，开始继续（用户命令）")
            start_run_job(manager, jid)
            return True, f"▶️ 任务 #{jid} 已恢复，开始继续扫描和下载..."

        elif action == "delete":
            # 群监听：移除监听映射（core/watch_monitor）
            if job["type"] == "watch":
                _wm.unregister_watch_by_job(jid)
            delete_job(jid)
            logger.info(f"⏹ 任务 #{jid} 已取消并删除（用户命令）")
            return True, f"⏹ 任务 #{jid} 已取消并删除"

        return False, f"❌ 未知控制动作: {action}"
    except Exception as e:
        logger.error(f"❌ 任务控制执行失败 jid={jid} action={action}: {e}", exc_info=True)
        return False, f"❌ 任务控制失败: {e}"


# ===================== 9. 自动下载接口（供 at_downloader 调用） =====================
# ===================== 10. 注册入口 =====================
def register(manager):
    init_db()
    
    # 注册停机回调（取消下载任务）【S3热重载幂等：防止重复累积】
    if shutdown_downloads not in manager.shutdown_callbacks:
        manager.shutdown_callbacks.append(shutdown_downloads)

    # 任务控制总线：注册本插件的任务控制执行器（channel/watch/auto/web）
    register_job_controller("channel", _job_controller)
    register_job_controller("watch", _job_controller)
    register_job_controller("auto", _job_controller)
    register_job_controller("web", _job_controller)

    # 清理遗留的 saved 类型任务（收藏夹监听插件 saved_mgr 已删除，不再支持；
    # 防止 web 任务列表残留死任务，停止/删除无控制器）
    try:
        for job in list_jobs():
            if job["type"] == "saved":
                delete_job(job["jid"])
                logger.info(f"🗑️ 已清理遗留收藏夹监听任务 #{job['jid']}")
    except Exception as e:
        logger.warning(f"⚠️ 清理遗留收藏夹任务失败: {e}")
    
    # 绑定 manager
    handle_dl_command.manager = manager
    
    # 注册命令（[2026-12-14] /dl_video /dl_photo 别名已删，统一走 /dl 链接 video|photo）
    register_handler(CommandHandler("dl", handle_dl_command), __name__)
    
    # 群监听核心初始化（core/watch_monitor：web 自动监听与任务恢复共用）
    _wm.setup(manager)

    # 网络恢复自动续跑：core 检测到断网恢复时调用本插件 resume_jobs
    # include_downloading=False：下载中任务由 download_engine 网络监控自续，避免 5 秒风暴
    register_resume_handler(lambda m: resume_jobs(m, include_downloading=False))

    # Web 下载请求桥回调注册（消费已迁到 core/web_bridge，由 core 自启轮询；
    # 本插件只需向桥注册"watch 监听"与"任务重启"处理器，网页下载行为与历史一致）
    try:
        from core import web_bridge as _wb
        async def _wb_restart(manager, jid, job_type):
            start_run_job(manager, jid)
        _wb.set_restart_job_callback(_wb_restart)
        logger.info("🌐 Web 下载请求桥回调已注册（消费由 core/web_bridge 负责）")
    except Exception as e:
        logger.warning(f"⚠️ Web 下载请求桥回调注册失败: {e}")
    
    # 启动时恢复未完成的任务（延迟3秒）【S3热重载幂等：只调度一次，避免每次reload重复扫描】
    if not getattr(manager, "_resume_scheduled", False):
        manager._resume_scheduled = True
        async def _delayed_resume():
            await asyncio.sleep(3)
            await resume_jobs(manager)
        from core.utils import create_task_safe
        create_task_safe(_delayed_resume())
    
    logger.info(f"✅ [{__MODULE_NAME__}] V3.0 已就绪（统一引擎+数据库驱动+速度统计，监听已下沉 core/watch_monitor）")
