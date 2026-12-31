# openbot\core\download_engine.py
"""
【core 下载引擎】全项目唯一的下载执行层（插件只依赖本模块，不互相依赖）。

边界：
  - 本模块只做"怎么下载"：网络状态管理、单文件原子下载（断点/去重/暂停中断）、
    批量调度（分批 + 全局限流 6 并发 + 失败自动重试）、停机清理。
  - auto 任务封装（create_auto_job/add_auto_task/run_auto_job）归本模块：
    at_downloader（转发自动下载）与 core/web_bridge（网页下载桥）共用。
  - "任务编排"（run_job 的 扫描→下载 流程、saved/watch 特殊分支、启动恢复、
    命令/监听）是插件业务，留在 features/downloader/（它从本模块 import 引擎能力）。
  - 所有数据库读写走 core.database；所有消息遍历底层走 core.media_scanner。

热重载保护：模块级可变状态（job_runtime/semaphore/active_*/network_event）
用 globals() 检查保留。core 模块不会被热重载，状态天然跨插件重载存活。
"""
import asyncio
import json
import logging
import os
import re
import shutil
import time

from telethon import types
from telethon.tl import functions as _funcs
# [v4-20261230] 限流异常单独认：FloodPremiumWaitError 不继承 FloodWaitError，
#   以前按 FloodWaitError 抓会漏，落到 except Exception 当失败 → 下一轮又打一遍。
try:
    from telethon.errors import FloodWaitError as _FloodWaitError
except Exception:  # pragma: no cover
    _FloodWaitError = None
try:
    from telethon.errors import FloodPremiumWaitError as _FloodPremiumWaitError
except Exception:  # pragma: no cover
    _FloodPremiumWaitError = None
_FLOOD_TYPES = tuple(t for t in (_FloodWaitError, _FloodPremiumWaitError) if t)

from core.database import (
    DOWNLOAD_DIR, JOB_CANCELLED, JOB_DONE, JOB_DOWNLOADING, JOB_PAUSED, JOB_WAIT_DL,
    TASK_DONE, TASK_DOWNLOADING, TASK_DUP_SKIP, TASK_FAILED, TASK_PENDING, TASK_SKIPPED, _db_conn,
    _extract_media_id, _persist_progress, add_task, create_job, get_job, get_job_stats,
    get_pending_tasks, is_media_downloaded, update_job_status, update_task_document_id,
    update_task_status, write_db_async,
)
# 统一取消息入口（带全局锁，避免多协程并发读同一连接 → readexactly 撞车）
from core.client_ops import get_messages as _get_messages
from core.client_ops import READ_TIMEOUT
# ★ [FIX-20261230-FG] 全局限流闸：撞墙后全体一起停，禁止各分块各自重试硬撞
from core.flood_guard import GUARD as _FLOOD

logger = logging.getLogger(__name__)

# ===================== 下载执行配置（.env 可调，默认值与历史行为一致） =====================
# 全局下载并发数（同时最多下载几个文件）
# [v4-20261230] 默认 6 → 1：正常基线的形态就是"一次只下一个文件"，6 个同时下
#   等于同一个账号的额度被 6 份抢（账户2 猛撞墙的形态）。要并行再往上调这个值。
DL_MAX_CONCURRENT = int(os.getenv("DL_MAX_CONCURRENT", "1"))
# 批量调度文件数（海量文件时分批，避免一次性创建上万个协程）
DL_BATCH_SIZE = int(os.getenv("DL_BATCH_SIZE", "50"))
# 失败自动重试次数
DL_RETRY_COUNT = int(os.getenv("DL_RETRY_COUNT", "1"))
# 下载进度落库间隔（秒）
DL_PROGRESS_INTERVAL = int(os.getenv("DL_PROGRESS_INTERVAL", "3"))
# 断网恢复检测间隔（秒）
DL_NETWORK_POLL = int(os.getenv("DL_NETWORK_POLL", "3"))
# 断网等待恢复上限（秒）：超过后任务放弃等待、重置为待下载（防网络长期不恢复导致任务永久挂起）
DL_NETWORK_MAX_WAIT = int(os.getenv("DL_NETWORK_MAX_WAIT", "600"))
# 单文件网络错误重试上限：频繁抖动网络下（断<恢复<断<恢复...）wait 永远到不了上限，
# 会导致单文件无限重试、永久持有并发信号量，其余任务饿死卡死。达到上限 → 标记待下载释放锁，
# 由任务层置 JOB_WAIT_DL，网络稳定后自动/手动续跑（治本：防并发锁泄漏死锁）
DL_FILE_NET_RETRY = int(os.getenv("DL_FILE_NET_RETRY", "8"))
# ★ [FIX-20261213-B6] 连续"零字节进展"网络失败上限：代理链路单块 ReadTimeout 时
# 网络事件仍是通的（get_me 正常），wait_for_network 立即返回 → 原实现会无休止重下同一文件，
# 任务永远停在「下载中」。连续该次数零进展即判失败，走正常的"有失败"收尾（可 /dl_continue）。
DL_FILE_NO_PROGRESS_LIMIT = int(os.getenv("DL_FILE_NO_PROGRESS_LIMIT", "2"))
# 网络正常期间自动续跑巡检间隔（秒）：短抖动下 WAIT_DL 任务靠它兜底恢复
DL_RESUME_POLL = int(os.getenv("DL_RESUME_POLL", "5"))
# 取消息/API 单次调用超时（秒）：防 telethon 请求在死连接上无限挂起不返回
DL_API_TIMEOUT = int(os.getenv("DL_API_TIMEOUT", "30"))
# 下载卡死判定（秒）：任务处于"下载中"但超过该时长无任何进度（progress 回调每 1s 刷新），
# 判定 Telethon 请求在死连接上挂死（代理断线/文件DC连接假死，get_me 探测正常检测不到）。
# 处置：断开 MTProto 连接强制唤醒挂死请求（连接断开会让挂起请求抛 ConnectionError）→
# 重置该任务下载中文件为待下载 + job 转 WAIT_DL → 网络巡检自动续跑重下（防永久卡死）。
DL_STUCK_TIMEOUT = int(os.getenv("DL_STUCK_TIMEOUT", "120"))
# 大文件分块并行下载：超过 DL_CHUNK_MIN_SIZE_MB 的文件分成 DL_CHUNK_PARTS 块并发下载
# 小文件（图片等）不走分块，保持单连接下载
DL_CHUNK_MIN_SIZE_MB = int(os.getenv("DL_CHUNK_MIN_SIZE_MB", "20"))
DL_CHUNK_PARTS = int(os.getenv("DL_CHUNK_PARTS", "4"))


def _max_parts_now() -> int:
    """[v7e-20261231] 「最高分块数」= 天花板，决定文件**切成几段**，运行时现读 os.environ。

    三个数各管一件事（别再合并成一个旋钮）：
      DL_ADAPT_MAX_PARTS（最高分块数）→ 天花板，也是切几段；
      DL_CHUNK_PARTS（使用块数）    → 开局先开几路并发；
      flood_guard 里的档位（level）  → 此刻实际几路，顺畅 +1 / 撞墙 -1 / 人也能手改。
    段数按天花板切，开局只放「使用块数」路，档位才在 1~天花板 之间有空间可升。
    """
    try:
        v = int(str(os.environ.get("DL_ADAPT_MAX_PARTS", "") or "").strip())
        if v > 0:
            return max(1, min(v, 16))
    except Exception:
        pass
    return max(1, DL_ADAPT_MAX_PARTS)


def _start_parts_now() -> int:
    """[v7e-20261231] 「使用块数」= 每个文件开局先开几路并发（现读，不用 import 期常量）。"""
    try:
        v = int(str(os.environ.get("DL_CHUNK_PARTS", "") or "").strip())
        if v > 0:
            return max(1, min(v, 16))
    except Exception:
        pass
    return max(1, DL_CHUNK_PARTS)


def _parts_now() -> int:
    """兼容旧调用点：语义等同「使用块数」（开局并发数）。"""
    return _start_parts_now()


def _speed_kb_now() -> int:
    """单块限速（KB/s）运行时现读；0 = 不限速。

    同 _parts_now：本模块在 ConfigManager 注入 os.environ 之前就被 import，
    模块常量 DL_CHUNK_SPEED_KB 会停在默认 0 → 网页里设的限速"保存时生效、
    一重启就失灵"。这里每次请求先读 os.environ，读不到才退回模块常量。
    """
    try:
        v = int(str(os.environ.get("DL_CHUNK_SPEED_KB", "") or "").strip())
        if v > 0:
            return v
    except Exception:
        pass
    return max(0, DL_CHUNK_SPEED_KB)


# 同时允许几个大文件分块：固定 1（一次只下一个文件）。实测正常基线的形态。
CHUNK_PARALLEL = 1

# ===================== 限流保护（自适应分块阶梯 v3，2026-12-30） =====================
# 正常基线（账户1 实测）：1 文件 × 4 块 × 单块不限速 = 13.7~14.7 MB/s；
# 同期撞 FloodPremiumWaitError 486 次仍维持 14 MB/s → 撞墙不等于要降速。
# 所以闸只在基线之上做加减，且只管「当前这个文件」，没有全站槽位：
#   顺畅 → 4 块一路往上加（每次 +1），最多到 DL_ADAPT_MAX_PARTS（v5 默认 4，不再默认冲到 8）
#   撞墙 → 该文件每次减一块（4→3→…→1），不一次砍半
#   撞墙同时给「账号」静默 DL_FLOOD_QUIET_MIN 起（服务端让等 X 秒就等满 X 秒，所有入口一起停）
#   1 块还撞 → 该文件休息 DL_FLOOD_REST_SEC 秒
DL_FLOOD_GUARD_ENABLED = os.getenv("DL_FLOOD_GUARD_ENABLED", "true").strip().lower() in ("1", "true", "yes", "on")
DL_ADAPT_ENABLED = os.getenv("DL_ADAPT_ENABLED", "true").strip().lower() in ("1", "true", "yes", "on")
DL_FLOOD_MAX_WAIT_SEC = int(os.getenv("DL_FLOOD_MAX_WAIT_SEC", "300"))
DL_ADAPT_MAX_PARTS = int(os.getenv("DL_ADAPT_MAX_PARTS", "4"))
DL_ADAPT_UP_BLOCKS = int(os.getenv("DL_ADAPT_UP_BLOCKS", "30"))
DL_ADAPT_LOCK_SEC = int(os.getenv("DL_ADAPT_LOCK_SEC", "600"))
DL_FLOOD_REST_SEC = int(os.getenv("DL_FLOOD_REST_SEC", "600"))
# 单块限速（KB/s）：0 = 不限速（默认，跟正常基线一致）；>0 时每块按该速率补睡
DL_CHUNK_SPEED_KB = int(os.getenv("DL_CHUNK_SPEED_KB", "0"))
# 撞墙后账号级静默下限（秒）：服务端让等 X 秒就等满 X 秒；X 小于这个值时按这个值等，
# 避免"秒数很小 → 立刻重试 → 再撞"的连撞。0 = 完全照服务端秒数（不推荐）
DL_FLOOD_QUIET_MIN = int(os.getenv("DL_FLOOD_QUIET_MIN", "10"))


def _apply_flood_config():
    """把 DL_* 常量灌进自适应阶梯（导入时一次，保存配置后再灌一次）。"""
    try:
        _FLOOD.configure(
            enabled=DL_FLOOD_GUARD_ENABLED,
            adapt=DL_ADAPT_ENABLED,
            max_wait=DL_FLOOD_MAX_WAIT_SEC,
            up_blocks=DL_ADAPT_UP_BLOCKS,
            lock_sec=DL_ADAPT_LOCK_SEC,
            rest_sec=DL_FLOOD_REST_SEC,
            max_parts=DL_ADAPT_MAX_PARTS,
            quiet_min=DL_FLOOD_QUIET_MIN,
        )
    except Exception as _fe:
        logger.warning(f"限流阶梯配置失败（用默认值继续）: {_fe}")
    # [20261231] 全局「忽略撞墙」：配置里开着就灌回闸（重启后不用手点也能保持）
    #   只在值真的变了才动，避免每次保存配置都把正在跑的冷却/静默清掉
    try:
        _ign = os.getenv("DL_IGNORE_FLOOD", "false").strip().lower() in ("1", "true", "yes", "on")
        if bool(getattr(_FLOOD, "_ignore_all", False)) != _ign:
            _FLOOD.set_global_ignore(_ign)
    except Exception as _fe2:
        logger.warning(f"全局忽略撞墙配置失败（用默认值继续）: {_fe2}")


_apply_flood_config()

# ===================== 引擎运行时状态（热重载保留） =====================
# 实时速度统计（内存，不持久化）
if "job_runtime" not in globals():
    job_runtime = {}  # jid -> {"speed": float, "current_file": str, "downloaded": int, "start_time": float}

# 下载被暂停的自定义异常（用于中断正在下载的文件）
class DownloadPausedError(Exception):
    pass

# 全局下载并发限制：同时最多 6 个下载
if "task_semaphore" not in globals():
    task_semaphore = asyncio.Semaphore(DL_MAX_CONCURRENT)

# 正在运行的任务集合（jid）：网络恢复自动续跑/用户重复命令/插件重复调度时的防重入，
# 避免同一任务被并发启动多个 _wrapper 互相踩踏（状态争抢、锁风暴、协程泄漏）
if "running_jobs" not in globals():
    running_jobs = set()

# 大文件分块：同时只跑 1 个文件的分块（一次一个文件是正常基线的形态）
if "chunk_semaphore" not in globals():
    chunk_semaphore = asyncio.Semaphore(CHUNK_PARALLEL)
    # 正在运行的下载任务集合（用于停机时取消）
    active_download_tasks = set()
    # 正在等待的恢复任务集合（用于停机时取消）
    active_resume_tasks = set()
    # 正在运行的 run_job 任务集合（用于停机时取消）
    active_run_jobs = set()

# Windows 文件名非法字符
INVALID_FILENAME_CHARS = r'[\\/:*?"<>|\r\n\t]'

# 全局网络状态事件：set=正常，clear=断开
if "network_event" not in globals():
    network_event = asyncio.Event()
    network_event.set()  # 默认网络正常
    network_monitor_started = False
    network_monitor_task = None  # 网络监控任务引用，用于停机时取消

# 收藏夹监听用户 ID（跨插件共享状态）：
# 由 mtproto 登录插件在 /mtlogin 成功后刷新，downloader 插件的收藏夹监听读取。
# 放 core 避免插件互相 import（插件只依赖 core）。
if "SAVED_USER_ID" not in globals():
    SAVED_USER_ID = None

# ===================== 全局磁盘预算（[FIX-20261212-R3]） =====================
# 原预检只按 file_size*1.2 + 200MB 判断，但分块下载的真实峰值是 2 倍：
#   .part0..N 合计 1x → 合并成 .temp 又 1x → 合并期间磁盘上同时存在 2x。
# 而且并发下载各自预检、各自都"刚好通过"，6 个并发的真实占用会远超剩余空间。
# 这里改成：按 2x 预留，并把"已被其它并发文件预留的字节"从可用空间里扣掉。
DISK_MARGIN_BYTES = int(os.getenv("DISK_MARGIN_MB", "200")) * 1024 * 1024

if "_disk_reserved" not in globals():
    _disk_reserved = 0          # 当前已预留字节（进程内）
if "_disk_lock" not in globals():
    _disk_lock = asyncio.Lock()


async def _disk_reserve(file_size, base_dir):
    """为一个文件预留 2x 磁盘；成功返回预留字节数，空间不足返回 False，取不到磁盘信息返回 None（放行）。"""
    global _disk_reserved
    need = int(max(int(file_size or 0), 0) * 2)
    async with _disk_lock:
        try:
            free = shutil.disk_usage(base_dir or ".").free
        except Exception as e:
            logger.debug(f"磁盘预算跳过（取不到目录信息）: {e}")
            return None
        if free - _disk_reserved - need < DISK_MARGIN_BYTES:
            logger.error(
                f"💾 磁盘预算不足：本文件需 {need/1024/1024/1024:.2f}GB，"
                f"已预留 {_disk_reserved/1024/1024/1024:.2f}GB，剩 {free/1024/1024/1024:.2f}GB")
            return False
        _disk_reserved += need
        return need


async def _disk_release(reserved):
    """归还预留额度（异常/取消路径也必须调用，否则额度泄漏会把后续下载饿死）。"""
    global _disk_reserved
    if not reserved:
        return
    async with _disk_lock:
        _disk_reserved = max(0, _disk_reserved - int(reserved))


# ===================== 网络状态管理 =====================
def is_network_error(e: Exception) -> bool:
    """判断异常是否为网络错误（断网、超时、连接断开等）"""
    # ★ [FIX-20261201-A] 磁盘/权限类 OSError 不是网络问题，必须先排除在外。
    #   否则磁盘满(ENOSPC=28)会被当成"断网" → 走 wait_for_network 无限等待 →
    #   任务永久卡死且永远不报"磁盘满"。errno: 28 ENOSPC / 122 超配额 /
    #   13 EACCES / 1 EPERM / 30 只读 / 5 EIO —— 这些重试一万次也不会好。
    if isinstance(e, OSError) and getattr(e, "errno", None) in (28, 122, 13, 1, 30, 5):
        return False
    # 常见网络异常类型
    if isinstance(e, (ConnectionError, TimeoutError, asyncio.TimeoutError, OSError)):
        return True
    # 限流不是断网：撞墙要走"按服务端秒数静默"，不能走"等网络恢复"
    if is_flood_error(e)[0]:
        return False
    # Telethon 相关错误：检查异常类名或消息
    err_name = type(e).__name__
    err_msg = str(e).lower()
    network_keywords = [
        "connection", "timeout", "timed out", "network", "disconnect",
        "closed the connection", "readexactly",
        "0 bytes read", "winerror", "10054", "10053",
    ]
    if any(kw in err_name.lower() for kw in network_keywords):
        return True
    if any(kw in err_msg for kw in network_keywords):
        return True
    return False


def is_flood_error(e: Exception):

    """是不是限流（420 Flood*）→ (是否, 服务端秒数, 是否 Premium)。
    优先按异常类型（Telethon 的 FloodWaitError / FloodPremiumWaitError），
    类型缺了才退回按类名判；不靠错误文本做正常处理。
    """
    try:
        if _FLOOD_TYPES and isinstance(e, _FLOOD_TYPES):
            name = type(e).__name__
            secs = getattr(e, "seconds", None)
            return True, secs, ("premium" in name.lower())
        name = type(e).__name__.lower()
        if "flood" in name:
            secs = getattr(e, "seconds", None)
            return True, secs, ("premium" in name)
    except Exception:
        pass
    return False, None, False


async def _wait_quiet(jid: int, secs: float):
    """账号静默期等待（可被暂停/取消打断）。撞墙后就走这里等满，不再硬试。"""
    end = time.time() + max(0.0, float(secs))
    while True:
        left = end - time.time()
        if left <= 0:
            return
        cur = get_job(jid)
        if not cur or cur["status"] in (JOB_PAUSED, JOB_CANCELLED):
            raise DownloadPausedError("下载被暂停/取消")
        await asyncio.sleep(min(2.0, left))


def on_network_error():
    """标记网络断开（由下载失败时调用）"""
    if network_event.is_set():
        network_event.clear()
        logger.warning("⚠️ 网络断开，下载等待恢复...")


async def wait_for_network(jid: int) -> bool:
    """等待网络恢复，同时检查任务暂停状态。返回 True=网络恢复，False=任务被暂停/等待超时"""
    if network_event.is_set():
        return True
    logger.info(f"⏳ 任务 #{jid} 等待网络恢复...")
    waited = 0.0
    while True:
        # ★ 事件驱动等待：network_event.set() 时立即唤醒返回，不依赖轮询检查。
        #   轮询检查（sleep 后查 is_set）会与网络波动频率产生共振——抖动周期≈探测间隔时，
        #   每次检查都恰好撞上 monitor 的 clear → waited 被反复累积到超时 → 任务误判 WAIT_DL。
        try:
            await asyncio.wait_for(network_event.wait(), timeout=DL_NETWORK_POLL)
            break  # 网络已恢复
        except asyncio.TimeoutError:
            pass
        waited += DL_NETWORK_POLL
        # 节流检查任务状态（不打断事件唤醒）
        current_job = get_job(jid)
        if not current_job or current_job["status"] in (JOB_PAUSED, JOB_CANCELLED):
            logger.info(f"⏸ 任务 #{jid} 等待网络恢复期间被暂停，退出")
            return False
        # 防卡死：等待超过上限则放弃（任务保持待下载，网络恢复后可重试/用户手动继续）
        if waited >= DL_NETWORK_MAX_WAIT:
            logger.warning(f"⏰ 任务 #{jid} 等待网络恢复超过 {DL_NETWORK_MAX_WAIT}s，放弃等待（任务保留为待下载）")
            return False
    logger.info(f"✅ 网络已恢复，任务 #{jid} 继续下载")
    return True


_resume_handler = None  # 插件注册的网络恢复续跑执行器（engine 只转发，不 import 插件）

def register_resume_handler(fn):
    """插件注册网络恢复时的自动续跑函数 fn(manager)（如 mt_downloader.resume_jobs）"""
    global _resume_handler
    _resume_handler = fn


async def network_monitor(manager):
    """后台网络监控：每 DL_NETWORK_POLL 秒主动检测 MTProto 连通性，标记断网/恢复。
    [FIX-20261024-B-03] 已按红线拆除主动重建/强制断连：
    - 删除 get_me 连续失败后的 mt.reconnect() 主动重建（网络恢复交 telethon 官方重连）
    - 删除卡死检测的 client.disconnect() 强制断连（下载层遇错已走 WAIT_DL 状态）
    仅保留网络事件标记（network_event set/clear）与 WAIT_DL 任务自动续跑机制。"""
    global network_event
    fail_streak = 0
    last_resume_check = 0.0
    last_stuck_check = 0.0  # 卡死检测上次检查时间
    while True:
        try:
            mt = getattr(manager, "mtproto_client", None)
            client = mt.client if mt else None
            if client:
                try:
                    # get_me 包超时：连接死而 telethon 不抛错时避免无限等待
                    await asyncio.wait_for(client.get_me(), timeout=min(DL_API_TIMEOUT, 10))
                    fail_streak = 0
                    # 连通成功
                    if not network_event.is_set():
                        network_event.set()
                        logger.info("✅ 网络已恢复，MTProto 已连接")
                    # ★ 网络正常期间定期巡检（默认每 5s）：自动续跑 WAIT_DL/PENDING 任务。
                    if _resume_handler and time.time() - last_resume_check >= DL_RESUME_POLL:
                        last_resume_check = time.time()
                        try:
                            await asyncio.wait_for(_resume_handler(manager), timeout=30.0)
                        except Exception as e:
                            logger.error(f"❌ 网络巡检自动续跑执行异常: {e}")
                    # ★ 卡死下载检测：下载中任务长时间无进度（progress 回调停更）=
                    #   Telethon 请求在死连接上挂死。
                    # [FIX-20261024-B-03] 不再 client.disconnect() 强制断连，仅将卡死任务
                    #   重置为 WAIT_DL 交由巡检续跑重下（网络恢复交 telethon 官方重连）。
                    if time.time() - last_stuck_check >= 30:
                        last_stuck_check = time.time()
                        try:
                            now = time.time()
                            conn = _db_conn()
                            dl_jobs = conn.execute(
                                "SELECT jid FROM jobs WHERE status=?", (JOB_DOWNLOADING,)).fetchall()
                            conn.close()
                            for (jid,) in dl_jobs:
                                rt = job_runtime.get(jid)
                                if rt and now - rt["last_time"] > DL_STUCK_TIMEOUT:
                                    logger.warning(
                                        f"⚠️ 任务 #{jid} 下载无进度超过 {DL_STUCK_TIMEOUT}s，"
                                        f"判定请求挂死 → 重置待下载，由巡检续跑重下")
                                    conn = _db_conn()
                                    conn.execute(
                                        "UPDATE tasks SET status=? WHERE jid=? AND status=?",
                                        (TASK_PENDING, jid, TASK_DOWNLOADING))
                                    conn.commit()
                                    conn.close()
                                    await write_db_async(update_job_status, jid, JOB_WAIT_DL)
                                    job_runtime.pop(jid, None)
                        except Exception as e:
                            logger.error(f"❌ 卡死下载检测异常: {e}")
                except Exception:
                    fail_streak += 1
                    # [FIX-20261024-B-03] 连续失败不再 mt.reconnect() 主动重建，
                    #   网络恢复交 telethon 官方自动重连（connection_retries），此处仅标记断网事件。
                    if network_event.is_set():
                        network_event.clear()
                        logger.warning("⚠️ 网络断开，下载等待恢复（telethon 官方重连中）...")
            else:
                # MTProto 客户端不存在，标记断网
                if network_event.is_set():
                    network_event.clear()
                    logger.warning("⚠️ 网络断开（MTProto 未就绪），下载等待恢复...")
        except Exception:
            # 连通失败，标记断网
            if network_event.is_set():
                network_event.clear()
                logger.warning("⚠️ 网络断开，下载等待恢复...")
        # ★ 探测间隔：无 sleep 时会高频空转 get_me()，占满事件循环导致 bot 卡死
        await asyncio.sleep(DL_NETWORK_POLL)


# ===================== 核心下载原子操作 =====================
def _is_video_document(document):
    if not document: return False
    mime = getattr(document, 'mime_type', '')
    if mime and mime.startswith('video/'): return True
    for attr in getattr(document, 'attributes', []):
        if isinstance(attr, types.DocumentAttributeVideo): return True
    return False


def _temp_downloaded_bytes(temp_base):
    """本轮尝试已落盘的字节数（.temp 或 .temp.partN 之和），用于判定"重试有没有真进展"。
    分块下载每轮重试都会以 wb 重新打开分片，所以只有比历史最好值更大才算有进展。"""
    total = 0
    try:
        if os.path.exists(temp_base):
            total += os.path.getsize(temp_base)
        parent = os.path.dirname(temp_base) or "."
        base_name = os.path.basename(temp_base)
        for name in os.listdir(parent):
            if name.startswith(base_name + ".part"):
                try:
                    total += os.path.getsize(os.path.join(parent, name))
                except OSError:
                    pass
    except Exception:
        return 0
    return total


async def download_single_file(client, jid, tid, msg_id, chat_id, chat_name):
    """下载单个文件，更新数据库状态和速度统计（全局并发限制6个）"""
    # 追踪当前任务到全局集合（用于停机时取消）
    current_task = asyncio.current_task()
    if current_task:
        active_download_tasks.add(current_task)
    try:
        async with task_semaphore:
            # 获取信号量后再次检查暂停/取消（防止等待期间被暂停）
            current_job = get_job(jid)
            if not current_job or current_job["status"] in (JOB_PAUSED, JOB_CANCELLED):
                return False

            net_retry = 0  # 单文件网络重试计数（防抖动网络无限重试占锁）
            flood_retry = 0  # [v4] 单文件撞限流计数（限流不占网络重试预算，但也要有上限）
            # ★ [FIX-20261213-B6] 连续"零字节进展"的网络失败计数：
            #   分块下载在代理链路上每块都可能 ReadTimeout（网络事件却是通的 →
            #   wait_for_network 立即返回），原实现会 8 次重试 × 任务级 3 轮 ≈ 无限
            #   重下同一个 0 进展文件，任务永远停在"下载中"。这里连续 2 次零进展即判失败。
            net_no_progress = 0
            _best_bytes = 0  # 历次尝试里达到的最大字节数（重试会从头重下，用于判"真的没进展"）
            while True:  # 网络错误重试循环：断网时等待恢复后重试，不标记失败
                try:
                    m = await _get_messages(client, chat_id, ids=msg_id)
                    if not m or not m.media:
                        # v1.2：源消息已删除/无媒体（空壳）→ 标记"已删除"而非"完成"
                        await write_db_async(update_task_status, tid, TASK_SKIPPED)
                        return True
                    # 提取媒体全局唯一ID（document.id / photo.id，用于下载成功后写库做全局去重）
                    media_id = _extract_media_id(m.media)

                    # ★ 全局去重：该媒体已在任意任务下载/登记过（跨任务、跨群）→ 跳过
                    #   修复：同一文件在转发下载/命令下载/群监听中出现时只下载一次
                    #   exclude_tid=tid：排除本任务自己的登记记录（否则刚登记的自己会误跳过）
                    if is_media_downloaded(media_id, exclude_tid=tid):
                        await write_db_async(update_task_document_id, tid, media_id)
                        await write_db_async(update_task_status, tid, TASK_DUP_SKIP)  # ★ 独立"去重跳过"状态（web 详情可列出）
                        logger.info(f"⏭ 文件已全局下载过（media_id={media_id}），跳过重复下载")
                        return True

                    # 构造保存路径
                    source_id = str(chat_id)
                    safe_chat_name = re.sub(INVALID_FILENAME_CHARS, '_', str(chat_name))
                    save_dir = os.path.join(DOWNLOAD_DIR, source_id, safe_chat_name)
                    os.makedirs(save_dir, exist_ok=True)

                    # 文件名（过滤非法字符）
                    fname = f"{msg_id}"
                    if hasattr(m.media, 'document') and m.media.document:
                        for attr in m.media.document.attributes:
                            if isinstance(attr, types.DocumentAttributeFilename):
                                # [FIX-20261024-B-13] file_name 可能为 None，str() 兜底防 re.sub TypeError
                                fname = str(attr.file_name) if attr.file_name else fname
                    fname = re.sub(INVALID_FILENAME_CHARS, '_', fname)
                    # 限制文件名长度（Windows 路径总长限制）
                    if len(fname) > 200:
                        name, ext = os.path.splitext(fname)
                        fname = name[:190] + ext
                    if "." not in fname:
                        if hasattr(m.media, 'document') and _is_video_document(m.media.document):
                            fname += ".mp4"
                        elif hasattr(m.media, 'photo') and m.media.photo:
                            fname += ".jpg"
                        else:
                            fname += ".file"

                    fpath = os.path.join(save_dir, fname)

                    # 获取预期文件大小（用于同名文件去重判断）
                    # ★ 修复：photo 无 document.size，取最大尺寸的字节数，否则去重判断失效
                    expected_size = 0
                    if hasattr(m.media, 'document') and m.media.document:
                        expected_size = m.media.document.size or 0
                    elif hasattr(m.media, 'photo') and m.media.photo:
                        try:
                            expected_size = m.media.photo.sizes[-1].size or 0
                        except Exception:
                            expected_size = 0

                    # 已存在则检查大小：同名同大小跳过，同名不同大小重命名
                    if os.path.exists(fpath):
                        existing_size = os.path.getsize(fpath)
                        if existing_size == expected_size and expected_size > 0:
                            # 同名同大小，是同一个文件，跳过
                            await write_db_async(update_task_document_id, tid, media_id)  # 记录媒体ID（供全局去重）
                            await write_db_async(update_task_status, tid, TASK_DONE)
                            return True
                        else:
                            # 同名不同大小，是不同文件，重命名保存
                            base, ext = os.path.splitext(fname)
                            counter = 1
                            while os.path.exists(fpath):
                                fname = f"{base}({counter}){ext}"
                                fpath = os.path.join(save_dir, fname)
                                counter += 1

                    # 速度统计初始化
                    if jid not in job_runtime:
                        job_runtime[jid] = {"speed": 0, "current_file": fname, "downloaded": 0, "start_time": time.time(), "last_bytes": 0, "last_time": time.time()}
                    job_runtime[jid]["current_file"] = fname
                    job_runtime[jid]["downloaded"] = 0
                    job_runtime[jid]["start_time"] = time.time()
                    job_runtime[jid]["last_bytes"] = 0
                    job_runtime[jid]["last_time"] = time.time()

                    await write_db_async(update_task_status, tid, TASK_DOWNLOADING)

                    # 下载回调：更新速度统计
                    # 【性能修复】DB 落库频率从 0.5s 降到 3s，且写入提交到线程池执行，
                    # 彻底避免大文件下载时 sqlite 同步 IO 阻塞事件循环导致命令无响应
                    last_db_write = 0.0
                    def progress_cb(current, total):
                        nonlocal last_db_write
                        now = time.time()
                        if now - last_db_write >= DL_PROGRESS_INTERVAL:
                            last_db_write = now
                            # 【优先】检查暂停/取消（单条 SELECT 很快，保持同步以能中断下载）
                            current_job = get_job(jid)
                            if not current_job or current_job["status"] in (JOB_PAUSED, JOB_CANCELLED):
                                raise DownloadPausedError("下载被暂停/取消")
                            # 进度落库：提交到线程池执行，不阻塞事件循环
                            try:
                                asyncio.get_running_loop().run_in_executor(
                                    None, _persist_progress, tid, current)
                            except Exception:
                                pass

                        # 速度统计（纯内存，不碰 DB）
                        if jid not in job_runtime: return
                        rt = job_runtime[jid]
                        elapsed = now - rt["last_time"]
                        if elapsed >= 1.0:
                            rt["speed"] = (current - rt["last_bytes"]) / elapsed if elapsed > 0 else 0
                            rt["last_bytes"] = current
                            rt["last_time"] = now
                        rt["downloaded"] = current

                    # 原子下载（大文件自动分块并行，小文件/图片单连）
                    temp_path = fpath + ".temp"
                    # [FIX-20261230-M1] 启动自愈：上次重启正好压在「.temp 合并完成 → os.rename」这一秒，
                    #   磁盘上 .temp 已是完整文件，数据库却还是「待下载」，原逻辑会整份重下（白丢整部流量）。
                    #   这里先看 .temp 尺寸是否已等于期望大小：是就直接改名 + 标完成，不再拉一遍。
                    #   尺寸不等（半截文件）时照旧走正常下载，不改变原行为。
                    try:
                        _tp_size = os.path.getsize(temp_path) if os.path.exists(temp_path) else -1
                    except Exception:
                        _tp_size = -1
                    if expected_size and _tp_size == int(expected_size) and not os.path.exists(fpath):
                        try:
                            os.rename(temp_path, fpath)
                            # 清掉上一轮残留的分片，避免下次误判
                            try:
                                _tdir = os.path.dirname(temp_path) or "."
                                _tbase = os.path.basename(temp_path)
                                for _n in os.listdir(_tdir):
                                    if _n.startswith(_tbase + ".part"):
                                        try:
                                            os.remove(os.path.join(_tdir, _n))
                                        except Exception:
                                            pass
                            except Exception:
                                pass
                            await write_db_async(update_task_document_id, tid, media_id)
                            await write_db_async(update_task_status, tid, TASK_DONE, downloaded_bytes=_tp_size)
                            logger.info(
                                f"♻️ 启动自愈：{fname} 已有完整 .temp（{_tp_size} 字节 == 应有大小），"
                                f"直接改名收尾，不再重下（省 {_tp_size/1024/1024:.1f}MB 流量）")
                            return True
                        except Exception as _he:
                            logger.warning(f"♻️ 启动自愈收尾失败，仍按正常下载继续：{_he}")
                    # [FIX-20261212-R3] 全局磁盘预算：并发下载各自预检会"各自都刚好通过"，
                    #   这里按 2x 预留并计入其它并发占用，预留不到直接失败（不写半截文件）。
                    _disk_need = await _disk_reserve(expected_size, save_dir)
                    if _disk_need is False:
                        logger.error(f"💾 磁盘预算不足，拒绝下载 tid={tid}（{fname}）")
                        await write_db_async(update_task_status, tid, TASK_FAILED)
                        return False
                    try:
                        # [FIX-20261209-A1] 必须看返回值：磁盘预检失败时 _download_file_chunked 会 return False，
                        #   原实现不看返回值，只判断 temp_path 是否存在——上次中断留下的旧 .temp 会被当成
                        #   本次下载成功，改名成正式文件并标 TASK_DONE（文件残缺但记录成功）。
                        #   注意：不删 .temp/.part，不影响重启后 resume_jobs 的重下流程。
                        _dl_ok = await _download_file_chunked(client, jid, tid, m, temp_path, progress_cb)

                        # [FIX-20261212-R2] 合并跑在线程池里，取消协程停不住它：
                        #   原来合并一返回就直接改名 + 标 TASK_DONE，用户在合并窗口里点了取消，
                        #   会出现"任务已是已取消，文件却已落成正式文件、任务记录还是完成"。
                        #   这里在提交（改名）之前再确认一次任务状态，已暂停/取消就把 .temp 留着回待下载。
                        _cur = get_job(jid)
                        if not _cur or _cur["status"] in (JOB_PAUSED, JOB_CANCELLED):
                            logger.info(f"⏸ 合并完成时任务 #{jid} 已暂停/取消，保留 .temp 待续传 tid={tid}")
                            await write_db_async(update_task_status, tid, TASK_PENDING)
                            return False

                        if _dl_ok is not False and os.path.exists(temp_path):
                            os.rename(temp_path, fpath)
                            await write_db_async(update_task_document_id, tid, media_id)  # 记录媒体ID（供全局去重）
                            # 合并完成：把下载进度刷成实际文件大小（分块下载 progress_cb 到不了最终值）
                            try:
                                _final_size = os.path.getsize(fpath)
                            except Exception:
                                _final_size = None
                            await write_db_async(update_task_status, tid, TASK_DONE, downloaded_bytes=_final_size)
                            return True
                        else:
                            await write_db_async(update_task_status, tid, TASK_FAILED)
                            return False
                    finally:
                        await _disk_release(_disk_need)

                except DownloadPausedError:
                    # 被暂停/取消中断，重置为待下载，下次继续
                    logger.debug(f"⏸ 下载被暂停 tid={tid}，重置为待下载")
                    await write_db_async(update_task_status, tid, TASK_PENDING)
                    return False
                except Exception as e:
                    if type(e).__name__ == "FileMigrateError":
                        # [FIX-20261024-B-04] 待运行时确认：telethon download_media 可能已内置 DC 迁移，
                        #   此处 _get_exported_sender 拿到 sender 后未用于后续下载（无效动作）。
                        #   若确认 telethon 内置迁移，可删除此分支；当前保留以维持重试计数语义。
                        dc_id = getattr(e, "new_dc", None) or getattr(e, "dc_id", None)
                        logger.info(f"🔄 文件位于另一 DC({dc_id})，迁移客户端后重试 tid={tid}")
                        try:
                            if dc_id:
                                await client._get_exported_sender(int(dc_id))
                        except Exception as me:
                            logger.warning(f"⚠️ DC 迁移失败: {me}")
                        net_retry += 1
                        if net_retry > DL_FILE_NET_RETRY:
                            logger.warning(f"⚠️ 单文件 DC 迁移重试达上限 tid={tid}，标记失败释放锁")
                            await write_db_async(update_task_status, tid, TASK_FAILED)
                            return False
                        continue
                    _is_flood, _fsec, _fprem = is_flood_error(e)
                    if _is_flood:
                        # [v4] 撞限流：不当作网络错误，按服务端秒数给账号静默，等满再续
                        flood_retry += 1
                        _left = _FLOOD.set_quiet(
                            _fsec, reason="FloodPremiumWait" if _fprem else "FloodWait")
                        if flood_retry > 30:
                            logger.warning(
                                f"⚠️ 单文件撞限流达 {flood_retry} 次，标记失败 tid={tid}（{fname}）")
                            await write_db_async(update_task_status, tid, TASK_FAILED)
                            return False
                        logger.info(
                            f"⏸ 下载撞限流 tid={tid}：账号静默 {_left:.0f}s 后继续"
                            f"（第 {flood_retry} 次{'，Premium' if _fprem else ''}）")
                        await _wait_quiet(jid, _left + 0.5)
                        continue
                    if is_network_error(e):
                        net_retry += 1
                        # ★ [FIX-20261213-B6] 零进展判定：本轮下载进度是否超过历史最好值
                        try:
                            _cur_bytes = _temp_downloaded_bytes(fpath + ".temp")
                        except Exception:
                            _cur_bytes = 0
                        if _cur_bytes > _best_bytes:
                            _best_bytes = _cur_bytes
                            net_no_progress = 0
                        else:
                            net_no_progress += 1
                        if net_no_progress >= DL_FILE_NO_PROGRESS_LIMIT:
                            logger.warning(
                                f"⛔ 文件连续 {net_no_progress} 轮零进展网络失败，判定失败 tid={tid}"
                                f"（{type(e).__name__}），不再无限重下")
                            await write_db_async(update_task_status, tid, TASK_FAILED)
                            return False
                        if net_retry > DL_FILE_NET_RETRY:
                            # ★ [FIX-20261213-B6] 达上限直接判失败（原为重置待下载 →
                            #   任务级再轮 3 遍 → 永久"下载中"，用户看不到失败也拿不到文件）
                            logger.warning(f"⚠️ 单文件网络重试达上限 tid={tid}（{net_retry}次），标记失败")
                            await write_db_async(update_task_status, tid, TASK_FAILED)
                            return False
                        # 网络错误：标记断网，等待恢复后重试，不标记失败
                        on_network_error()
                        logger.info(f"⏳ 下载遇网络错误 tid={tid}（第{net_retry}次），等待网络恢复...")
                        if not await wait_for_network(jid):
                            # 等待期间被暂停/取消，重置为待下载，不标记失败
                            await write_db_async(update_task_status, tid, TASK_PENDING)
                            return False
                        # 网络恢复，重试下载（continue while 循环）
                        continue
                    else:
                        # 非网络错误，标记失败
                        logger.error(f"下载失败 tid={tid}: {e}")
                        await write_db_async(update_task_status, tid, TASK_FAILED)
                        return False
    finally:
        if current_task:
            active_download_tasks.discard(current_task)


async def _download_file_chunked(client, jid, tid, msg, temp_base, progress_cb):
    """大文件分块并行下载（批次 B）。

    文件大小 >= DL_CHUNK_MIN_SIZE_MB 时启用：用 MTProto GetFileRequest 按 offset
    分成 DL_CHUNK_PARTS 段并发拉取，写 temp_base.partN，全部完成后合并为 temp_base。
    小文件/图片/photo 走 download_media 单连接（行为与历史完全一致）。

    限流防护：
      - 同时只允许 1 个大文件分块（chunk_semaphore）
      - 分块段内遇到 FloodWait/瞬时网络错误 → 退避重试，不触发全局断网标志
      - 连续 3 次失败才抛给外层（真断网才走全局等待恢复）
    """
    doc = getattr(getattr(msg, "media", None), "document", None)
    file_size = (doc.size or 0) if doc else 0

    # ★ [FIX-20261212-R3] 写盘前先看磁盘：按真实峰值 2x + 200MB 余量
    #   （分块 .partN 合计 1x，合并成 .temp 再占 1x，合并窗口真的需要两倍空间）。
    #   预检失败（如 Windows 上取不到目录）一律放行，不影响正常下载。
    try:
        _need = int(file_size * 2) + DISK_MARGIN_BYTES
        _free = shutil.disk_usage(os.path.dirname(temp_base) or ".").free
        if _free < _need:
            logger.error(
                f"💾 磁盘空间不足，拒绝下载 tid={tid}："
                f"需 {_need/1024/1024/1024:.2f}GB / 剩 {_free/1024/1024/1024:.2f}GB"
            )
            if tid:
                await write_db_async(update_task_status, tid, TASK_FAILED)
            return False
    except Exception as _se:
        logger.debug(f"空间预检跳过 tid={tid}: {_se}")

    # 非大文件 → 单连接下载（photo / 小文件 / 未知大小）
    if not doc or file_size < DL_CHUNK_MIN_SIZE_MB * 1024 * 1024:
        # ★ 防挂死：小文件 download_media 网络波动时可能永久挂起（内部重试不停），
        #   加超时保护，超时抛 TimeoutError → 外层按网络错误等待恢复后重试
        await asyncio.wait_for(
            client.download_media(msg, file=temp_base, progress_callback=progress_cb),
            timeout=max(READ_TIMEOUT * 2, 60),
        )
        return True

    # [v4-20261230] 去掉分块互斥锁 chunk_semaphore："同时只跑一个文件"这件事
    #   已经由 task_semaphore（DL_MAX_CONCURRENT，默认 1）统一管，这里再套一层 =
    #   同一个意思写了两遍，还会和文件级并发互相等（两套口径）。
    if True:
        loc = types.InputDocumentFileLocation(
            id=doc.id, access_hash=doc.access_hash,
            file_reference=doc.file_reference, thumb_size="",
        )
        step = 1024 * 1024  # 大文件每次拉取 1MB

        # 分段边界（最后一段吃余数）
        # 【关键】Telegram 大文件 GetFileRequest 要求 offset 是 1MB 块的倍数，
        # 因此段起点必须对齐到 step，否则报 OffsetInvalidError
        _blocks = max(1, file_size // step)
        # [v7e-20261231] 段数按「最高分块数」切（天花板）；开局并发只放「使用块数」路，
        #   剩下的段先等着，闸按档位放行 —— 这样档位才有空间往上加（1~天花板）。
        n_seg = max(1, min(_max_parts_now(), _blocks))
        _start_parts = max(1, min(_start_parts_now(), n_seg))
        logger.info(f"⚡ 大文件 {file_size/1024/1024:.1f}MB 启用分块下载"
                    f"（切 {n_seg} 段，开局 {_start_parts} 路并发，天花板 {_max_parts_now()} 块）")
        seg_size = (file_size // n_seg) // step * step
        segments = []
        for i in range(n_seg):
            start = i * seg_size
            end = file_size if i == n_seg - 1 else (i + 1) * seg_size
            if end > start:
                segments.append((start, end))

        # ★ [20261231] 断点续传：分段方案落盘（temp_base + ".plan"）。
        #   修掉的是"任何一次网络重试 / 重启 / 续跑都必须整文件从 0 重下"：
        #   某段连续 3 次网络错误 → raise → 其余段被取消 → finally 把未完成的
        #   .part 删掉 → 外层重试只能从 0。用户看到的"下到 80% 多又从头上"就是它。
        #   现在：同文件同 step 就沿用上次的段边界接着下，只补没下完的部分。
        _plan_path = temp_base + ".plan"
        _plan = {"file_size": int(file_size), "step": int(step),
                 "n_seg": len(segments), "segs": [[s, e] for s, e in segments]}
        _resume = False
        try:
            if os.path.exists(_plan_path):
                with open(_plan_path, "r", encoding="utf-8") as _pf:
                    _old = json.load(_pf)
                if (int(_old.get("file_size") or 0) == int(file_size)
                        and int(_old.get("step") or 0) == int(step)
                        and _old.get("segs")):
                    # 沿用旧方案：即使这次算出来的块数变了，也以已落盘的分段为准，
                    # 否则段边界一动，之前下的分片就全部作废（等于白下）。
                    segments = [(int(a), int(b)) for a, b in _old["segs"]]
                    _plan["n_seg"] = len(segments)
                    _plan["segs"] = [[a, b] for a, b in segments]
                    _resume = True
        except Exception as _pe:
            logger.debug(f"续传方案读取失败（按重下处理）: {_pe}")
            _resume = False
        if not _resume:
            # 首次 / 换了文件：清掉目录里同名旧分片，免得和新方案的段边界错位
            try:
                _pdir = os.path.dirname(temp_base) or "."
                _pbase = os.path.basename(temp_base)
                _dropped = 0
                for _n in os.listdir(_pdir):
                    if _n.startswith(_pbase + ".part"):
                        try:
                            _dropped += os.path.getsize(os.path.join(_pdir, _n))
                            os.remove(os.path.join(_pdir, _n))
                        except Exception:
                            pass
                if _dropped:
                    logger.info(f"🧹 清理旧分片 {_dropped/1024/1024:.1f}MB（方案不复用）")
            except Exception:
                pass
        try:
            os.makedirs(os.path.dirname(_plan_path) or ".", exist_ok=True)
            with open(_plan_path, "w", encoding="utf-8") as _pf:
                json.dump(_plan, _pf, ensure_ascii=False)
        except Exception:
            pass

        # 限流闸按「这个文件」记账：cap=切了几段（天花板），start=开局开几路（使用块数）
        guard_key = f"doc{doc.id}"
        _FLOOD.open(guard_key, cap=len(segments), start=_start_parts)
        # [v6b-20261230] 这个任务如果开了「忽略撞墙」，把标记带到这个文件上（换文件也不丢）
        try:
            _FLOOD.apply_job_ignore(guard_key, jid)
        except Exception:
            pass
        # [v5-20261230] 把当前在下的 guard_key 挂到 job_runtime，详情页才能读到
        #   "这个任务正在下的这个文件现在几个分块、是不是在休息"（纯展示，不参与调度）
        try:
            _rt5 = job_runtime.get(jid)
            if _rt5 is not None:
                _rt5["guard_key"] = guard_key
                _rt5["parts_total"] = len(segments)
                _rt5["parts_start"] = len(segments)
        except Exception:
            pass

        done_bytes = 0
        # 续传：先把已存在的分片算进总进度，否则界面从 0 开始、看着像"从头下了"
        for _i, (_s, _e) in enumerate(segments):
            _p = f"{temp_base}.part{_i}"
            if os.path.exists(_p):
                try:
                    done_bytes += min(os.path.getsize(_p), _e - _s)
                except OSError:
                    pass
        if done_bytes > 0:
            logger.info(
                f"♻️ 断点续传：已续上 {done_bytes/1024/1024:.1f}MB / "
                f"{file_size/1024/1024:.1f}MB（{len(segments)} 块方案不变），只补剩下的")
        seg_lock = asyncio.Lock()

        async def _dl_seg(idx, start, end):
            nonlocal done_bytes
            seg_path = f"{temp_base}.part{idx}"
            seg_expected = end - start
            seg_done = 0
            fail_streak = 0  # 连续网络/限流失败次数
            sender = None  # 目标 DC sender（None=主连接；FileMigrateError 后切换）
            # ★ [20261231] 分片级续传：本轮已落盘的字节按 1MB 块对齐后作为起点。
            #   Telegram 的 GetFileRequest 要求 offset 是 1MB 的整数倍，所以
            #   半块尾巴必须截掉（否则 OffsetInvalidError）。
            _have = 0
            try:
                if os.path.exists(seg_path):
                    _sz = os.path.getsize(seg_path)
                    _aligned = (_sz // step) * step
                    if _aligned != _sz:
                        try:
                            with open(seg_path, "r+b") as _tf:
                                _tf.truncate(_aligned)
                        except Exception:
                            _aligned = 0
                    _have = min(_aligned, seg_expected)
            except Exception:
                _have = 0
            seg_done = _have
            if _have >= seg_expected:
                logger.info(f"♻️ 分块 {idx+1} 已完整（{_have/1024/1024:.1f}MB），跳过")
                return
            if _have > 0:
                logger.info(
                    f"♻️ 分块 {idx+1} 续传：已有 {_have/1024/1024:.1f}/"
                    f"{seg_expected/1024/1024:.1f}MB，从 +{_have/1024/1024:.1f}MB 继续")
            try:
                with open(seg_path, "ab" if _have > 0 else "wb") as f:
                    offset = start + _have
                    while offset < end:
                        # 暂停/取消检查（同步查询，保持能中断）
                        current_job = get_job(jid)
                        if not current_job or current_job["status"] in (JOB_PAUSED, JOB_CANCELLED):
                            raise DownloadPausedError("下载被暂停/取消")
                        # 大文件固定 1MB 块：服务器会自动截断文件尾部的剩余字节，
                        # 传 min() 会让尾部 limit<1MB 触发 LimitInvalidError
                        limit = step
                        mig_streak = 0  # FileMigrateError 连续次数（迁移成功即清零）
                        while True:
                            try:
                                # 断网挂起保护：裸 GetFileRequest 挂起会永久占并发锁/分块锁
                                _req = _funcs.upload.GetFileRequest(
                                    location=loc, offset=offset, limit=limit,
                                    precise=True, cdn_supported=True,
                                )
                                # ★ 自适应阶梯：抢一个"在途名额"（名额数=该文件当前分块档位，
                                #   撞墙冷却也在这里等；不影响别的文件）
                                await _FLOOD.gate(guard_key)
                                # ★ [20261231] 限速计时起点必须放在 gate() 之后：
                                #   gate 里的撞墙冷却/排队是"等"不是"传"，若把它算进传输耗时，
                                #   撞墙越频繁限速睡眠被抵扣得越多，DL_CHUNK_SPEED_KB 形同虚设。
                                _req_at = time.monotonic()
                                try:
                                    if sender is not None:
                                        res = await asyncio.wait_for(
                                            sender.send(_req), timeout=READ_TIMEOUT)
                                    else:
                                        res = await asyncio.wait_for(
                                            client(_req), timeout=READ_TIMEOUT)
                                finally:
                                    _FLOOD.release(guard_key)
                                _FLOOD.ok(guard_key)
                                break
                            except Exception as e:
                                # ★ FileMigrateError：文件位于另一 DC，必须用目标 DC 的
                                #   sender 发送（client() 永远走主 DC → 无限 FileMigrateError）
                                if type(e).__name__ == "FileMigrateError":
                                    dc_id = getattr(e, "new_dc", None) or getattr(e, "dc_id", None)
                                    mig_streak += 1
                                    if mig_streak >= 3:
                                        logger.warning(
                                            f"⚡ 分块 {idx} 连续 {mig_streak} 次 FileMigrateError，标记失败交回任务层")
                                        raise
                                    try:
                                        if dc_id:
                                            sender = await client._borrow_exported_sender(int(dc_id))
                                            logger.info(
                                                f"🔄 文件位于另一 DC({dc_id})，已切换目标 DC 发送分块 {idx}")
                                            mig_streak = 0
                                            continue
                                    except Exception as me:
                                        logger.warning(f"⚠️ DC 迁移失败: {me}")
                                        await asyncio.sleep(1.5)
                                        continue
                                    raise
                                # ★ [v4] 撞限流：先给「账号」静默（服务端让等就等满），
                                #   再把这个文件的档位降一块；冷却期所有入口一起停发新请求。
                                _is_flood, _fsec, _fprem = is_flood_error(e)
                                if _is_flood:
                                    _w = _FLOOD.flood(guard_key,
                                                      _fsec,
                                                      premium=_fprem)
                                    logger.info(
                                        f"⚡ 分块 {idx} 撞限流({type(e).__name__})，"
                                        f"账号静默 + 本文件退避 {_w:.1f}s")
                                    if _FLOOD.enabled:
                                        continue  # 下一轮在 gate() 里等满静默
                                    await asyncio.sleep(_w)
                                    continue
                                # 瞬时网络错误：段级退避重试，不触发全局断网
                                if is_network_error(e):
                                    fail_streak += 1
                                    if fail_streak >= 3:
                                        logger.warning(f"⚡ 分块 {idx} 连续 {fail_streak} 次失败({_name})，交回全局恢复")
                                        raise
                                    wait = 1.5 * fail_streak
                                    logger.info(f"⚡ 分块 {idx} 网络错误({_name})，{wait:.1f}s 后重试")
                                    await asyncio.sleep(wait)
                                    continue
                                raise
                        fail_streak = 0
                        if isinstance(res, types.upload.FileCdnRedirect):
                            raise RuntimeError("CDN 重定向文件暂不支持分块，请把 DL_CHUNK_MIN_SIZE_MB 调大后重试")
                        if not res.bytes:
                            break  # 服务器无数据返回，避免死循环
                        # ★ 磁盘写入放到线程池：同步 f.write 在事件循环里会阻塞
                        #   大文件 4 块并发 × 1MB 高频写入时，IO 慢会拖住整个循环
                        #   （apscheduler 循环任务 missed / 命令响应延迟），线程池写消除阻塞
                        await asyncio.get_running_loop().run_in_executor(None, f.write, res.bytes)
                        offset += len(res.bytes)
                        seg_done += len(res.bytes)
                        async with seg_lock:
                            done_bytes += len(res.bytes)
                        # 进度回调（内部含暂停检查 + 进度落库 + 速度统计）
                        progress_cb(done_bytes, file_size)
                        # ★ 单块限速（DL_CHUNK_SPEED_KB > 0 才生效，0=不限速=正常基线）
                        #   按"这一块耗时不得短于 1MB/目标速率"补睡，把请求密度压下来
                        #   [20261231] 用 _speed_kb_now() 现读，防模块常量停在 import 时的 0
                        _speed_kb = _speed_kb_now()
                        if _speed_kb > 0:
                            _need = len(res.bytes) / float(_speed_kb * 1024)
                            _cost = time.monotonic() - _req_at
                            if _need > _cost:
                                await asyncio.sleep(_need - _cost)
                        # ★ 分块进度日志（每 30s 一次）：大文件下载静默期长，
                        #   不打日志会让用户误判卡死（实际在下载）；定期报进度
                        _last_log = globals().get("_chunk_progress_last_log", {})
                        _now = time.time()
                        if _now - _last_log.get(idx, 0) >= 30:
                            _last_log[idx] = _now
                            globals()["_chunk_progress_last_log"] = _last_log
                            logger.info(
                                f"⚡ 分块 {idx+1}/{len(segments)} 下载中 "
                                f"{done_bytes/1024/1024:.1f}/{file_size/1024/1024:.1f}MB")
            finally:
                # 归还导出的 DC sender（Telethon 借用模式：用完必须归还，协程需 await）
                if sender is not None:
                    try:
                        await client._return_exported_sender(sender)
                    except Exception:
                        pass
                # ★ [20261231] 未下完的分片**保留**（原来是直接 os.remove）。
                #   删掉等于把本次进度清零：外层网络重试 / 重启续跑 / /dl_continue
                #   全都只能从 0 重下，用户就会看到"下到 80% 又从头上"。
                #   保留后由 _dl_seg 开头的续传逻辑按 1MB 对齐接着写；
                #   被暂停/取消也一样保留，续跑即续传。
                if seg_done < seg_expected:
                    logger.info(
                        f"💾 分块 {idx+1} 未完成（{seg_done/1024/1024:.1f}/"
                        f"{seg_expected/1024/1024:.1f}MB），保留分片供续传")

        async def _guarded(idx, start, end):
            # ★ 分片不再重复获取全局并发信号量：外层 download_single_file 已持有 1 个额度，
            #   嵌套 acquire 同一 Semaphore 会让 1 个大文件占 1+DL_CHUNK_PARTS 个额度，
            #   当 DL_MAX_CONCURRENT < 1+DL_CHUNK_PARTS 时分片互相等额度 → 死锁。
            await _dl_seg(idx, start, end)

        # 并发下载所有分片；任一失败/暂停 → 取消其余分片后传播异常
        seg_tasks = [asyncio.ensure_future(_guarded(i, s, e)) for i, (s, e) in enumerate(segments)]
        try:
            await asyncio.gather(*seg_tasks)
        except Exception:
            for t in seg_tasks:
                if not t.done():
                    t.cancel()
            await asyncio.gather(*seg_tasks, return_exceptions=True)
            raise

        # 全部完成：合并分片 → temp_base（线程池执行避免阻塞事件循环）
        await asyncio.get_running_loop().run_in_executor(
            None, _merge_chunk_parts, temp_base, len(segments), segments)
        # 合并成功：清掉续传方案（本次文件已收尾，下次同名文件重新起方案）
        try:
            if os.path.exists(_plan_path):
                os.remove(_plan_path)
        except Exception:
            pass
        logger.info(f"⚡ 分块下载完成并合并: {temp_base}")
        return True


def _merge_chunk_parts(temp_base, parts_count, segments=None):
    """把 temp_base.part0..partN-1 顺序合并为 temp_base，删除分片。

    [20261231] 传 segments 时先逐个校验分片尺寸 == 该段应有长度：
    续传是按 1MB 对齐接着写的，若某段短了（磁盘满/被截断）还照样合并，
    就会拼出一个"长度对但中间缺块"的坏文件 —— 宁可在这一步报错重下。
    """
    if segments:
        bad = []
        for i, (s, e) in enumerate(segments):
            seg_path = f"{temp_base}.part{i}"
            want = e - s
            try:
                got = os.path.getsize(seg_path) if os.path.exists(seg_path) else -1
            except OSError:
                got = -1
            if got != want:
                bad.append(f"part{i} {got}/{want}")
        if bad:
            raise RuntimeError("分片尺寸不符，拒绝合并：" + "；".join(bad[:4]))

    with open(temp_base, "wb") as out:
        for i in range(parts_count):
            seg_path = f"{temp_base}.part{i}"
            with open(seg_path, "rb") as sf:
                shutil.copyfileobj(sf, out, 1024 * 1024)
            try:
                os.remove(seg_path)
            except Exception:
                pass



# ============ 全局下载队列（多任务排队，一次只跑一个） ============
# 背景：一个账号的带宽就那么多，几个任务同时开跑会互相抢，速度忽快忽慢。
# 现在改成：不管同时启动几个任务，下载阶段一律排队，前一个跑完才轮到下一个。
# 用「当前协程是不是持有者」识别重入，避免任务内部再调本函数时自己把自己堵死。
# 排队用轮询而不是 asyncio.Lock：排队期间任务被 /dl_stop 停止时要能立刻退出排队，
# 否则旧的等待协程会一直占着任务编号，/dl_continue 会回"已在运行，忽略重复启动"（恢复失效）。
if "_queue_holder" not in globals():
    _queue_holder = None      # 当前持有下载权的协程 id
if "_queue_depth" not in globals():
    _queue_depth = 0          # 重入深度（同一协程嵌套调用时累加）


async def _queue_enter(jid):
    """取全局下载队列。返回 got=拿到并开始下载 / reenter=自己已持有（重入）/ abort=排队期间被停止"""
    global _queue_holder, _queue_depth
    cur = asyncio.current_task()
    cid = id(cur) if cur is not None else 0
    if cid and _queue_holder == cid:
        _queue_depth += 1
        return "reenter"
    announced = False
    while True:
        if _queue_holder is None:
            _queue_holder = cid
            _queue_depth = 1
            logger.info(f"▶️ 任务 #{jid} 取得下载队列，开始下载")
            return "got"
        if not announced:
            logger.info(f"⏳ 任务 #{jid} 排队中：上一个任务还在下载，等它跑完再开始")
            announced = True
        await asyncio.sleep(0.5)
        try:
            cur_job = get_job(jid)
        except Exception:
            cur_job = None
        if not cur_job or cur_job.get("status") in (JOB_PAUSED, JOB_CANCELLED):
            logger.info(f"⏸ 任务 #{jid} 排队期间被停止/取消，退出队列等待")
            return "abort"


def _queue_exit():
    """归还下载队列（只有持有者真正释放；重入按层退）"""
    global _queue_holder, _queue_depth
    cur = asyncio.current_task()
    if cur is None or _queue_holder != id(cur):
        return
    _queue_depth -= 1
    if _queue_depth <= 0:
        _queue_depth = 0
        _queue_holder = None


async def download_pending_tasks(manager, jid, bypass_lock=False):
    """防并发壳：同一任务同时只允许一个下载循环在跑（try/finally 保证释放）
    bypass_lock=True：外层调用方已持有任务锁（run_job/download_by_ids 包装），
    内部下载不应被外层自己的锁挡住（否则搜刮/单条任务扫描后下载永不启动，任务卡死在下载中）
    另加全局队列：多任务同时开跑时排队，一次只下一个任务（2026-12-30）"""
    if not bypass_lock and jid in running_jobs:
        logger.info(f"任务 #{jid} 下载循环已在运行，跳过（防并发双跑）")
        return
    running_jobs.add(jid)
    try:
        state = await _queue_enter(jid)
        if state == "abort":
            return
        await download_pending_tasks_impl(manager, jid)
    finally:
        _queue_exit()
        running_jobs.discard(jid)


async def download_pending_tasks_impl(manager, jid):
    """下载任务中所有待下载的文件（失败自动重试 DL_RETRY_COUNT 次）
    注意：本函数不负责设置任务状态为下载中，由调用者负责。
    下载完成后：普通任务→JOB_DONE，收藏夹任务→保持JOB_DOWNLOADING（监听模式）
    """
    job = get_job(jid)
    if not job: return

    # 开头就检查：如果已经被暂停/取消，直接返回，不开始任何下载
    if job["status"] in (JOB_PAUSED, JOB_CANCELLED):
        logger.info(f"⏸ 任务 #{jid} 已暂停/取消，跳过下载")
        return

    client = manager.mtproto_client.client
    bot = manager.bot_app.bot
    user_chat_id = job["user_chat_id"]
    is_saved = (job["type"] in ("saved", "watch"))

    async def _dl_one(task):
        # 每次下载前检查暂停/取消（双保险）
        current_job = get_job(jid)
        if not current_job or current_job["status"] in (JOB_PAUSED, JOB_CANCELLED):
            return
        await download_single_file(client, jid, task["tid"], task["msg_id"], task["chat_id"], task["chat_name"])

    async def _dl_batches(items, batch_size=DL_BATCH_SIZE):
        """分批调度下载：避免海量待下载文件一次性创建上万个协程（配合全局限流 DL_MAX_CONCURRENT 并发），
        每批结束后检查暂停/取消，避免无谓调度剩余批次"""
        for i in range(0, len(items), batch_size):
            await asyncio.gather(*(_dl_one(t) for t in items[i:i + batch_size]))
            cur = get_job(jid)
            if not cur or cur["status"] in (JOB_PAUSED, JOB_CANCELLED):
                return

    # 第一轮下载
    pending = get_pending_tasks(jid)
    if not pending:
        if not is_saved:
            await write_db_async(update_job_status, jid, JOB_DONE)
            try:
                await bot.send_message(user_chat_id, f"✅ 任务 #{jid} 已完成（无待下载文件）")
            except Exception as e:
                logger.warning(f"📨 任务 #{jid} 完成通知发送失败: {e}")
        else:
            logger.info(f"📡 任务 #{jid} 无待下载文件，进入持续监听模式")
        return

    stats = get_job_stats(jid)
    logger.info(f"📥 任务 #{jid} 开始下载 | 总计 {stats['total']} | 已完成 {stats['done']} | 待下载 {stats['pending']} | 失败 {stats['failed']}")
    await _dl_batches(pending)

    # 检查是否被暂停/取消
    current_job = get_job(jid)
    if not current_job or current_job["status"] in (JOB_PAUSED, JOB_CANCELLED):
        logger.info(f"⏸ 任务 #{jid} 已暂停，停止下载")
        return

    # 失败自动重试（DL_RETRY_COUNT 次）：把失败的文件重置为待下载后重新下载
    for _round in range(DL_RETRY_COUNT):
        current_job = get_job(jid)
        if not current_job or current_job["status"] in (JOB_PAUSED, JOB_CANCELLED):
            logger.info(f"⏸ 任务 #{jid} 重试期间被暂停，停止")
            return

        conn = _db_conn()
        failed_count = conn.execute("SELECT COUNT(*) FROM tasks WHERE jid=? AND status=?", (jid, TASK_FAILED)).fetchone()[0]
        if failed_count > 0:
            logger.info(f"📥 任务 #{jid} 第 {_round + 1} 轮完成，{failed_count} 个失败，自动重试 {_round + 1}/{DL_RETRY_COUNT}")
            conn.execute("UPDATE tasks SET status=? WHERE jid=? AND status=?", (TASK_PENDING, jid, TASK_FAILED))
            conn.commit()
        conn.close()

        if failed_count == 0:
            break

        retry_pending = get_pending_tasks(jid)
        if retry_pending:
            await _dl_batches(retry_pending)

    # 最终检查
    final_job = get_job(jid)
    if final_job and final_job["status"] not in (JOB_PAUSED, JOB_CANCELLED):
        remaining = get_pending_tasks(jid)
        stats = get_job_stats(jid)
        if not remaining:
            if is_saved:
                # 收藏夹任务：下载完成但保持下载中状态（持续监听新消息）
                logger.info(f"📡 任务 #{jid} 历史文件下载完成，进入持续监听模式")
            else:
                await write_db_async(update_job_status, jid, JOB_DONE)
                _skip_note = f" | 跳过: {stats['skipped']}" if stats["skipped"] else ""
                try:
                    await bot.send_message(user_chat_id, f"✅ 任务 #{jid} 下载完成\n总计: {stats['total']} | 成功: {stats['done']} | 失败: {stats['failed']}{_skip_note}")
                except Exception as e:
                    logger.warning(f"📨 任务 #{jid} 完成通知发送失败: {e}")
        else:
            await write_db_async(update_job_status, jid, JOB_WAIT_DL)
            _skip_note2 = f" | 跳过: {stats['skipped']}" if stats["skipped"] else ""
            try:
                await bot.send_message(user_chat_id, f"⚠️ 任务 #{jid} 下载完成但有失败\n总计: {stats['total']} | 成功: {stats['done']} | 失败: {stats['failed']}{_skip_note2}\n用 /dl_continue #{jid} 重新下载失败的文件")
            except Exception as e:
                logger.warning(f"📨 任务 #{jid} 失败通知发送失败: {e}")


async def shutdown_downloads():
    """停机时取消所有下载任务、恢复任务、run_job任务和网络监控，等待它们结束（最多2秒）"""
    global network_monitor_task
    tasks_to_cancel = list(active_download_tasks) + list(active_resume_tasks) + list(active_run_jobs)
    if network_monitor_task:
        tasks_to_cancel.append(network_monitor_task)
        network_monitor_task = None

    if not tasks_to_cancel:
        return
    logger.info(f"🛑 取消 {len(tasks_to_cancel)} 个后台任务（下载+恢复+run_job+网络监控）...")
    for task in tasks_to_cancel:
        task.cancel()
    try:
        await asyncio.wait_for(
            asyncio.gather(*tasks_to_cancel, return_exceptions=True),
            timeout=2.0
        )
        logger.info("✅ 所有后台任务已取消")
    except asyncio.TimeoutError:
        logger.warning("⚠️ 取消超时，强制退出")


# ===================== auto 任务封装（at_downloader / core.web_bridge 共用） =====================
def create_auto_job(user_chat_id, source_name="转发自动下载"):
    """创建自动下载任务，返回 jid（类型 auto：文件已登记，直接下载）"""
    return create_job("auto", source_name, "auto", user_chat_id)


def add_auto_task(jid, msg_id, chat_id, chat_name, file_name="", file_size=0, document_id=None, source_id=None):
    """添加自动下载文件记录（创建时即写入媒体ID）"""
    return add_task(jid, msg_id, chat_id, chat_name, file_name, file_size, document_id, source_id)


async def run_auto_job(manager, jid):
    """执行自动下载任务：重置中断文件 → 直接下载（auto/web 已登记，不扫描）
    防重入：任务已在运行则忽略重复启动（网络恢复续跑/命令重复触发安全）。
    ★ 防重入必须保持到下载真正结束：若在 download_pending_tasks 完成前释放，
      网络恢复续跑会与正在跑的下载并发 → 同一文件被下载两次（同名重命名/重复下载）。"""
    if jid in running_jobs:
        logger.warning(f"🔄 任务 #{jid} 已在运行，忽略重复启动")
        return None
    running_jobs.add(jid)
    current = asyncio.current_task()
    active_run_jobs.add(current)
    try:
        await _run_auto_job_impl(manager, jid)
    finally:
        active_run_jobs.discard(current)
        running_jobs.discard(jid)


async def _run_auto_job_impl(manager, jid):
    try:
        job = get_job(jid)
        if not job:
            return
        # 重置上次中断时停留在"下载中"状态的文件为"待下载"
        conn = _db_conn()
        try:
            conn.execute(
                "UPDATE tasks SET status = ? WHERE jid = ? AND status = ?",
                (TASK_PENDING, jid, TASK_DOWNLOADING),
            )
            conn.commit()
        finally:
            conn.close()
        if job["status"] in (JOB_PAUSED, JOB_CANCELLED):
            return
        await write_db_async(update_job_status, jid, JOB_DOWNLOADING)
        await download_pending_tasks(manager, jid, bypass_lock=True)
    except Exception as e:
        # ★ 防裸崩：后台任务异常必须回收，否则 asyncio 报
        #   "Task exception was never retrieved" 且任务状态卡死在"下载中"
        logger.error(f"❌ 任务 #{jid} 执行异常: {e}")
        try:
            cur = get_job(jid)
            if cur and cur["status"] not in (JOB_PAUSED, JOB_CANCELLED):
                remaining = get_pending_tasks(jid)
                if not remaining:
                    await write_db_async(update_job_status, jid, JOB_DONE)
                else:
                    await write_db_async(update_job_status, jid, JOB_WAIT_DL)
        except Exception:
            pass


# ===================== 任务控制总线（纯转发，无业务） =====================
# 下载插件（features/downloader/mt_downloader）启动时把自己的任务控制执行器注册进来；
# 独立插件 features/task_mgr/task_manager.py 调 control_job 控制任务。
# core 只做转发口，不包含任何下载/监听业务逻辑。
# 按任务类型注册控制器：每个插件注册自己任务类型的控制执行器（互不 import）。
# features/downloader/mt_downloader 注册 channel/watch/auto/web；
# （saved 收藏夹监听插件 saved_mgr 已删除，遗留 saved 任务由 mt_downloader register 时自动清理）
if "_job_controllers" not in globals():
    _job_controllers = {}  # job_type -> fn

def register_job_controller(job_type, fn):
    """插件注册某任务类型的控制执行器 fn(manager, jid, action, update=None) -> (ok: bool, msg: str)"""
    _job_controllers[job_type] = fn

async def control_job(manager, jid, action, update=None):
    """任务管理插件调用：按任务类型把控制动作转发给对应执行器。返回 (ok, msg)。"""
    if not _job_controllers:
        return False, "❌ 任务控制器未注册（下载插件未加载）"
    from core.database import get_job
    job = get_job(jid)
    if not job:
        return False, f"⚠️ 任务 #{jid} 不存在"
    fn = _job_controllers.get(job["type"])
    if not fn:
        return False, f"❌ 任务类型({job['type']})无控制器"
    try:
        return await fn(manager, jid, action, update)
    except Exception as e:
        return False, f"❌ 任务控制失败: {e}"


# ===================== 兼容旧名字（慢慢迁移） =====================
# 这些原来是私有（下划线开头），现在改成公开了。旧代码还在用旧名字，先兼容着。
_download_pending_tasks = download_pending_tasks
_download_single_file = download_single_file
_is_network_error = is_network_error
_wait_for_network = wait_for_network
_running_jobs = running_jobs


# ---- 配置热更新（保存后由 core.config_runtime 调用）----
def _refresh_from_env():
    """重算本模块的模块级常量（保存配置后由 core.config_runtime 调用）"""
    global DL_BATCH_SIZE, DL_RETRY_COUNT, DL_PROGRESS_INTERVAL, DL_NETWORK_POLL, DL_NETWORK_MAX_WAIT, DL_FILE_NET_RETRY, DL_FILE_NO_PROGRESS_LIMIT, DL_RESUME_POLL, DL_API_TIMEOUT, DL_STUCK_TIMEOUT, DL_CHUNK_MIN_SIZE_MB, DISK_MARGIN_BYTES
    global DL_FLOOD_GUARD_ENABLED, DL_ADAPT_ENABLED, DL_FLOOD_MAX_WAIT_SEC, DL_ADAPT_MAX_PARTS
    global DL_ADAPT_UP_BLOCKS, DL_ADAPT_LOCK_SEC, DL_FLOOD_REST_SEC, DL_CHUNK_SPEED_KB
    global DL_FLOOD_QUIET_MIN
    # 注意：DL_MAX_CONCURRENT / DL_CHUNK_PARTS 是并发类参数，
    # 故意不在这里重算 —— 运行中热改会让并发闸门瞬间跳变、易撞限流，必须重启生效。
    DL_BATCH_SIZE = int(os.getenv("DL_BATCH_SIZE", "50"))
    DL_RETRY_COUNT = int(os.getenv("DL_RETRY_COUNT", "1"))
    DL_PROGRESS_INTERVAL = int(os.getenv("DL_PROGRESS_INTERVAL", "3"))
    DL_NETWORK_POLL = int(os.getenv("DL_NETWORK_POLL", "3"))
    DL_NETWORK_MAX_WAIT = int(os.getenv("DL_NETWORK_MAX_WAIT", "600"))
    DL_FILE_NET_RETRY = int(os.getenv("DL_FILE_NET_RETRY", "8"))
    DL_FILE_NO_PROGRESS_LIMIT = int(os.getenv("DL_FILE_NO_PROGRESS_LIMIT", "2"))
    DL_RESUME_POLL = int(os.getenv("DL_RESUME_POLL", "5"))
    DL_API_TIMEOUT = int(os.getenv("DL_API_TIMEOUT", "30"))
    DL_STUCK_TIMEOUT = int(os.getenv("DL_STUCK_TIMEOUT", "120"))
    DL_CHUNK_MIN_SIZE_MB = int(os.getenv("DL_CHUNK_MIN_SIZE_MB", "20"))
    DISK_MARGIN_BYTES = int(os.getenv("DISK_MARGIN_MB", "200")) * 1024 * 1024
    # 限流保护参数（保存即生效）
    DL_FLOOD_GUARD_ENABLED = os.getenv("DL_FLOOD_GUARD_ENABLED", "true").strip().lower() in ("1", "true", "yes", "on")
    DL_ADAPT_ENABLED = os.getenv("DL_ADAPT_ENABLED", "true").strip().lower() in ("1", "true", "yes", "on")
    DL_FLOOD_MAX_WAIT_SEC = int(os.getenv("DL_FLOOD_MAX_WAIT_SEC", "300"))
    DL_ADAPT_MAX_PARTS = int(os.getenv("DL_ADAPT_MAX_PARTS", "4"))
    DL_ADAPT_UP_BLOCKS = int(os.getenv("DL_ADAPT_UP_BLOCKS", "30"))
    DL_ADAPT_LOCK_SEC = int(os.getenv("DL_ADAPT_LOCK_SEC", "600"))
    DL_FLOOD_REST_SEC = int(os.getenv("DL_FLOOD_REST_SEC", "600"))
    DL_CHUNK_SPEED_KB = int(os.getenv("DL_CHUNK_SPEED_KB", "0"))
    DL_FLOOD_QUIET_MIN = int(os.getenv("DL_FLOOD_QUIET_MIN", "10"))
    _apply_flood_config()

try:
    from core.config_runtime import register_refresher as _reg_cfg_rt
    _reg_cfg_rt(_refresh_from_env)
except Exception:  # pragma: no cover
    pass
