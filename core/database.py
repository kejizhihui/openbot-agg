# openbot\core\database.py
"""
【core 数据层】全项目统一数据库入口（插件只依赖本模块，不互相依赖）。

职责：
  1. 路径与连接：BASE_DIR / DOWNLOAD_DIR / DB_PATH / _db_conn（WAL + 30s timeout，
     解决多线程/热重载并发写同一 SQLite 文件的 locked 问题）
  2. 主表结构：init_db() 建 jobs/tasks 表 + 历史迁移
  3. 数据操作：jobs（create/update/get/list/delete）、tasks（add/update/pending/stats）
  4. 全局去重：_extract_media_id / is_media_downloaded / update_task_document_id
  5. 展示工具：format_size

插件自己的专属表（如 look 插件的 group_files/web_requests/dialogs）由各插件自建，
core 不感知也不管理它们。
"""
import asyncio
import concurrent.futures
import logging
import os
import re
import sqlite3
import threading
import time
from datetime import datetime

from telethon import types

logger = logging.getLogger(__name__)

# ===================== 路径 =====================
# core/database.py 位于 <项目根>/core/ 下，向上两层即项目根（与 features/downloader/ 不同，那里是三层）
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DOWNLOAD_DIR = os.path.join(BASE_DIR, "download")   # 下载媒体文件目录
DATA_DIR = os.path.join(BASE_DIR, "data")            # 数据库/数据统一目录(方案B)
os.makedirs(DOWNLOAD_DIR, exist_ok=True)
os.makedirs(DATA_DIR, exist_ok=True)
DB_PATH = os.path.join(DATA_DIR, "download_tasks.db")

# look.db（web请求队列 + dialogs + system_status）— 公共前台，所有插件共用
LOOK_DB_PATH = os.path.join(DATA_DIR, "look.db")

# ===================== 状态常量 =====================
# 任务状态
JOB_PENDING = 0      # 待扫描
JOB_SCANNING = 1     # 扫描中
JOB_WAIT_DL = 2      # 待下载
JOB_DOWNLOADING = 3  # 下载中
JOB_DONE = 4         # 已完成
JOB_PAUSED = 5       # 已暂停
JOB_CANCELLED = 6    # 已取消
JOB_LISTENING = 7    # 监听中（纯监听任务：只自动下载该群以后的新文件，不扫描历史）

# 文件状态
TASK_PENDING = 0
TASK_DOWNLOADING = 1
TASK_DONE = 2
TASK_FAILED = 3
TASK_SKIPPED = 4    # 已删除/无媒体（源文件已失效，跳过下载）
TASK_DUP_SKIP = 5   # 去重跳过（该媒体已在其他任务下载过，全局去重跳过）


# 全局写锁：串行化所有写操作（WAL 模式下多连接并发写会触发 30s busy timeout，
# 高并发下载/扫描时写竞争会把事件循环阻塞数十秒 → bot 假死。单锁串行后每次写毫秒级）
# [FIX-20261212-R7] 必须是可重入锁 RLock：
#   write_db_async(fn) 会先拿这把锁再执行 fn，而 fn（update_task_status / create_job 等）
#   内部同样 `with _write_lock:` —— 用普通 Lock 时同一线程二次获取即自死锁：
#   写线程永远卡在 fn 里，主线程建任务时也卡在锁上 → 整个 bot 事件循环冻死（12-12 实测）。
#   RLock 允许同一线程重复进入，不同线程仍然互斥，语义不变。
_write_lock = threading.RLock()


# 【线程池写执行器】根治"同步锁冻结事件循环"：
# 所有带 _write_lock 的写操作若直接在 asyncio 事件循环里同步执行，
# 锁被高并发写竞争占用时（下载/投稿/AI 同时写），会把整个事件循环阻塞数十秒，
# 导致 get_updates 停摆、命令积压、自愈协程失灵、重启后回放。
# 这里把"加锁+写"整体丢进线程池，锁竞争发生在独立线程，事件循环永不被冻结。
_db_writer_pool = concurrent.futures.ThreadPoolExecutor(
    max_workers=2, thread_name_prefix="dbwriter")


def _run_write_locked(fn, *args, **kwargs):
    """在线程池线程里加锁执行写函数（不碰事件循环）"""
    with _write_lock:
        return fn(*args, **kwargs)


async def write_db_async(fn, *args, **kwargs):
    """异步执行带锁写函数：锁在线程池线程，不冻结事件循环。
    供 asyncio 事件循环内的写调用点使用（await write_db_async(update_job_status, jid, st)）。
    同步调用方仍可继续直接调原写函数。"""
    loop = asyncio.get_running_loop()
    # [FIX-20261024-B-01] run_in_executor 不收 kwargs，改用 lambda 包装 _run_write_locked
    return await loop.run_in_executor(
        _db_writer_pool, lambda: _run_write_locked(fn, *args, **kwargs))


def _db_conn():
    """统一数据库连接：WAL 已在 init_db 一次性开启（journal_mode 是库级持久属性），
    这里只设 busy_timeout，避免每次连接重复 PRAGMA journal_mode=WAL——
    该 PRAGMA 在存在并发连接时可能互相等待/报错，高并发下会把事件循环阻塞数十秒。"""
    conn = sqlite3.connect(DB_PATH, timeout=30)
    try:
        conn.execute("PRAGMA busy_timeout=30000")
    except Exception:
        pass
    return conn


def init_db():
    """初始化数据库，自动升级表结构"""
    conn = _db_conn()
    # [FIX-20261024-B-05] 补一次 WAL pragma（幂等）：此前注释称已开 WAL 但实际未执行，
    # 新库落默认 rollback 模式，并发读写性能差。journal_mode 是库级持久属性，设一次即可。
    try:
        conn.execute("PRAGMA journal_mode=WAL")
    except Exception:
        pass
    # jobs 表：任务主表
    conn.execute('''CREATE TABLE IF NOT EXISTS jobs (
        jid INTEGER PRIMARY KEY AUTOINCREMENT,
        type TEXT NOT NULL,
        source TEXT,
        tag TEXT,
        status INTEGER DEFAULT 0,
        user_chat_id INTEGER,
        last_msg_id INTEGER DEFAULT 0,
        created_at TEXT,
        updated_at TEXT,
        mode TEXT,
        filter_text TEXT
    )''')
    # tasks 表：文件明细
    conn.execute('''CREATE TABLE IF NOT EXISTS tasks (
        tid INTEGER PRIMARY KEY AUTOINCREMENT,
        jid INTEGER NOT NULL,
        msg_id INTEGER,
        chat_id INTEGER,
        chat_name TEXT,
        file_name TEXT,
        file_size INTEGER DEFAULT 0,
        status INTEGER DEFAULT 0,
        downloaded_bytes INTEGER DEFAULT 0,
        created_at TEXT,
        updated_at TEXT,
        document_id TEXT,
        source_id TEXT
    )''')
    # ★ 大数据量性能优化（AI调教）：tasks 建索引——去重(is_media_downloaded)/续下载/统计全靠
    #   document_id、jid+status 查询，缺索引会全表扫(SCAN tasks)：10万文件下载阶段单次去重13ms，
    #   10万次约22分钟纯SQLite且同步阻塞事件循环导致bot假死。建索引后降到µs级。
    conn.execute("CREATE INDEX IF NOT EXISTS idx_tasks_document_id ON tasks(document_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_tasks_jid_status ON tasks(jid, status)")
    # 兼容旧表：添加 document_id 列（媒体全局唯一ID，用于全局去重）
    try:
        cols = [row[1] for row in conn.execute("PRAGMA table_info(tasks)").fetchall()]
        if "document_id" not in cols:
            conn.execute("ALTER TABLE tasks ADD COLUMN document_id TEXT")
    except Exception as e:
        # [FIX-20261205-P-02] 迁移失败不再静默：加不上列会直接让全局去重失效
        logger.warning(f"⚠️ 迁移 tasks.document_id 失败（全局去重将失效）: {e}")
    # 兼容旧表：添加 source_id 列（真实来源ID：转发任务=转发来源群/用户ID，非转发=所在会话ID）
    try:
        cols = [row[1] for row in conn.execute("PRAGMA table_info(tasks)").fetchall()]
        if "source_id" not in cols:
            conn.execute("ALTER TABLE tasks ADD COLUMN source_id TEXT")
    except Exception as e:
        # [FIX-20261205-P-02] 迁移失败留痕（source_id 缺失会影响转发来源统计）
        logger.warning(f"⚠️ 迁移 tasks.source_id 失败: {e}")
    # 兼容旧表：添加扫描进度字段（用于扫描中途关闭后续扫）
    try:
        cols = [row[1] for row in conn.execute("PRAGMA table_info(jobs)").fetchall()]
        if "scan_progress_id" not in cols:
            conn.execute("ALTER TABLE jobs ADD COLUMN scan_progress_id INTEGER DEFAULT NULL")
        if "scan_start_id" not in cols:
            conn.execute("ALTER TABLE jobs ADD COLUMN scan_start_id INTEGER DEFAULT NULL")
        if "scan_scanned" not in cols:
            conn.execute("ALTER TABLE jobs ADD COLUMN scan_scanned INTEGER DEFAULT 0")
        if "scan_total" not in cols:
            conn.execute("ALTER TABLE jobs ADD COLUMN scan_total INTEGER DEFAULT 0")
        if "scan_identified" not in cols:
            conn.execute("ALTER TABLE jobs ADD COLUMN scan_identified INTEGER DEFAULT 0")
    except Exception as e:
        # [FIX-20261205-P-02] 迁移失败留痕（扫描进度字段缺失会导致续扫从 0 开始）
        logger.warning(f"⚠️ 迁移 jobs.scan_* 字段失败（续扫进度可能丢失）: {e}")
    # [2026-12-30] 兼容旧表：添加任务模式/条件原文列（/xzrw 任务详情要显示"这任务是干嘛的"）
    #   mode   = 模式枚举（all/latest/kw/ids/range/auto/watch/web）
    #   filter_text = 下发时的条件原文（如 latest:50 video、12345,12350-12355）
    try:
        cols = [row[1] for row in conn.execute("PRAGMA table_info(jobs)").fetchall()]
        if "mode" not in cols:
            conn.execute("ALTER TABLE jobs ADD COLUMN mode TEXT")
        if "filter_text" not in cols:
            conn.execute("ALTER TABLE jobs ADD COLUMN filter_text TEXT")
    except Exception as e:
        # 加不上列只是页面显示退化成"按 tag 反推"，不影响下载本身
        logger.warning(f"⚠️ 迁移 jobs.mode / filter_text 失败（任务条件将退回按 tag 反推）: {e}")
    # [FIX-20261214-N03] 清掉历史遗留的空字段 last_scanned_id：
    #   该列从未被任何代码写入，实际断点续扫由 media_cache 按对话维护
    #   （min/max msg_id + scan_complete），任务表这列只会误导排查。
    #   SQLite <3.35 不支持 DROP COLUMN，失败就保留物理列（代码已不读不写，无副作用）。
    try:
        cols = [row[1] for row in conn.execute("PRAGMA table_info(jobs)").fetchall()]
        if "last_scanned_id" in cols:
            conn.execute("ALTER TABLE jobs DROP COLUMN last_scanned_id")
            logger.info("🧹 已删除 jobs.last_scanned_id 空字段（断点续扫以 media_cache 为准）")
    except Exception as e:
        logger.info(f"ℹ️ jobs.last_scanned_id 物理列保留（本机 SQLite 不支持 DROP COLUMN）: {e}")
    # 兼容旧表：如果存在旧表 dl_tasks 和 active_jobs，保留但不再使用
    conn.commit()
    conn.close()


# ===================== 数据库操作 =====================
def _now():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


# ===================== 任务模式（/xzrw 显示用） =====================
# [2026-12-30] 任务表原来只存 tag（链接之后的原始筛选串），页面看不出这任务是
#   "全量 / 最新N / 关键词 / 指定ID / 转发自动"。这里给它一个稳定枚举 + 人话，
#   历史任务不必回填：tag 本身就是条件原文，直接反推即可。
JOB_MODE_TEXT = {
    "all": "全量扫描",
    "latest": "最新 N 条",
    "kw": "关键词筛选",
    "ids": "指定消息 ID",
    "range": "日期 / ID 区间",
    "auto": "转发自动",
    "watch": "频道监听",
    "web": "网页下发",
}


def derive_job_mode(job_type, tag):
    """从任务类型 + tag 反推任务模式（枚举值见 JOB_MODE_TEXT）"""
    t = str(tag or "").strip()
    jt = str(job_type or "").strip().lower()
    if jt == "auto":
        return "auto"
    if jt == "watch":
        return "watch"
    if jt == "web":
        return "web"
    if t.startswith("ids:"):
        return "ids"
    if t and re.match(r"^[0-9,\-\s]+$", t):
        return "ids"          # 直接传纯 ID 串（没带 ids: 前缀）也按指定 ID 认
    low = t.lower()
    parts = low.split()
    if not parts or low == "all":
        return "all"
    if any(p.startswith("latest:") for p in parts):
        return "latest"
    if any(p.startswith("from:") or p.startswith("to:") for p in parts):
        return "range"
    if any(p.startswith("min_id:") or p.startswith("max_id:") for p in parts):
        return "range"
    return "kw"


def derive_media_text(tag):
    """从条件串里推媒体类型（video/photo 类型词）"""
    low = str(tag or "").lower()
    has_v = ("video" in low) or ("视频" in low)
    has_p = ("photo" in low) or ("图片" in low)
    if has_v and not has_p:
        return "只下视频"
    if has_p and not has_v:
        return "只下图片"
    return "视频+图片"


def create_job(job_type, source, tag, user_chat_id, mode=None, filter_text=None):
    with _write_lock:
        """创建任务，返回 jid

        mode / filter_text 不传时自动按 type + tag 推导，调用方不必改全部调用点。
        """
        conn = _db_conn()
        try:
            now = _now()
            mode = mode or derive_job_mode(job_type, tag)
            if filter_text is None:
                filter_text = str(tag or "")
            cursor = conn.execute(
                "INSERT INTO jobs (type, source, tag, status, user_chat_id, created_at, updated_at, mode, filter_text) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (job_type, source, tag, JOB_PENDING, user_chat_id, now, now, mode, filter_text)
            )
            jid = cursor.lastrowid
            conn.commit()
            return jid
        finally:
            # [FIX-20261024-B-08] try/finally 确保异常路径连接不泄漏
            conn.close()


def find_active_job(source, tag=None):
    """任务层去重：查同来源（+同筛选）且未完成任务（扫描中/待下载/下载中/监听中）。

    完成/取消/暂停的任务允许重新创建（用户可能删了文件重下 / 换参数重试）。
    tag 传 None 时只按来源匹配（单条链接 source 含消息ID，天然唯一）。
    """
    conn = _db_conn()
    try:  # [FIX-20261209-B1] 异常路径也要关连接
        if tag is not None:
            row = conn.execute(
                "SELECT jid, status FROM jobs WHERE source = ? AND tag = ? "
                "AND status NOT IN (?, ?, ?) ORDER BY jid DESC LIMIT 1",
                (source, tag, JOB_DONE, JOB_CANCELLED, JOB_PAUSED),
            ).fetchone()
        else:
            row = conn.execute(
                "SELECT jid, status FROM jobs WHERE source = ? "
                "AND status NOT IN (?, ?, ?) ORDER BY jid DESC LIMIT 1",
                (source, JOB_DONE, JOB_CANCELLED, JOB_PAUSED),
            ).fetchone()
    finally:
        conn.close()
    return {"jid": row[0], "status": row[1]} if row else None


def update_job_status(jid, status):
    with _write_lock:
        conn = _db_conn()
        try:
            conn.execute("UPDATE jobs SET status = ?, updated_at = ? WHERE jid = ?", (status, _now(), jid))
            conn.commit()
        finally:
            # [FIX-20261024-B-08] try/finally 确保异常路径连接不泄漏
            conn.close()


def update_job_scan_progress(jid, scanned, total, identified):
    """扫描进度写 jobs 表（/dls 扫描中显示 X/Y）。低频调用（media_scanner 每50条回调一次）"""
    with _write_lock:
        conn = _db_conn()
        try:
            conn.execute(
                "UPDATE jobs SET scan_scanned = ?, scan_total = ?, scan_identified = ?, updated_at = ? WHERE jid = ?",
                (scanned, total, identified, _now(), jid),
            )
            conn.commit()
        finally:
            # [FIX-20261024-B-08] try/finally 确保异常路径连接不泄漏
            conn.close()


def get_job(jid):
    conn = _db_conn()
    # ★ 修复(2026-10-05)：scan_* 迁移列顺序为 progress_id/start_id/scanned/total/identified，
    #   原固定位置索引 row[10..13] 全部错位 +1 且漏读 scan_identified → /dls 扫描进度显示错乱。
    #   改用列名定位（dict(row)），不受迁移列顺序影响。
    conn.row_factory = sqlite3.Row
    try:  # [FIX-20261209-B1] 异常路径也要关连接
        row = conn.execute("SELECT * FROM jobs WHERE jid = ?", (jid,)).fetchone()
    finally:
        conn.close()
    if not row: return None
    d = dict(row)
    return {
        "jid": d["jid"], "type": d["type"], "source": d["source"], "tag": d["tag"],
        "status": d["status"], "user_chat_id": d["user_chat_id"], "last_msg_id": d["last_msg_id"],
        "created_at": d["created_at"], "updated_at": d["updated_at"],
        "scan_progress_id": d.get("scan_progress_id"),
        "scan_scanned": d.get("scan_scanned") or 0,
        "scan_total": d.get("scan_total") or 0,
        "scan_identified": d.get("scan_identified") or 0,
        "mode": d.get("mode") or derive_job_mode(d.get("type"), d.get("tag")),
        "filter_text": d.get("filter_text") if d.get("filter_text") is not None else (d.get("tag") or ""),
    }


def list_jobs(status_filter=None, limit=200):
    """列出所有任务，可选状态过滤（默认最多 200 条，避免任务多时 /dls 列表被截断）"""
    conn = _db_conn()
    try:  # [FIX-20261209-B1] 异常路径也要关连接
        conn.row_factory = sqlite3.Row
        if status_filter is not None:
            rows = conn.execute("SELECT * FROM jobs WHERE status = ? ORDER BY jid DESC", (status_filter,)).fetchall()
        else:
            rows = conn.execute("SELECT * FROM jobs ORDER BY jid DESC LIMIT ?", (limit,)).fetchall()
    finally:
        conn.close()
    result = []
    for row in rows:
        d = dict(row)
        result.append({
            "jid": d["jid"], "type": d["type"], "source": d["source"], "tag": d["tag"],
            "status": d["status"], "user_chat_id": d["user_chat_id"], "last_msg_id": d["last_msg_id"],
            "created_at": d["created_at"], "updated_at": d["updated_at"],
            "scan_scanned": d.get("scan_scanned") or 0,
            "scan_total": d.get("scan_total") or 0,
            "scan_identified": d.get("scan_identified") or 0,
            "mode": d.get("mode") or derive_job_mode(d.get("type"), d.get("tag")),
            "filter_text": d.get("filter_text") if d.get("filter_text") is not None else (d.get("tag") or ""),
        })
    return result


def delete_job(jid):
    with _write_lock:
        """删除任务及其所有文件记录（仅数据层；运行时状态清理见 core.download_engine）"""
        conn = _db_conn()
        try:
            conn.execute("DELETE FROM tasks WHERE jid = ?", (jid,))
            conn.execute("DELETE FROM jobs WHERE jid = ?", (jid,))
            conn.commit()
        finally:
            # [FIX-20261024-B-08] try/finally 确保异常路径连接不泄漏
            conn.close()


def add_task(jid, msg_id, chat_id, chat_name, file_name="", file_size=0, document_id=None, source_id=None, status=None):
    with _write_lock:
        """添加文件记录，返回 tid"""
        conn = _db_conn()
        try:
            now = _now()
            cursor = conn.execute(
                "INSERT INTO tasks (jid, msg_id, chat_id, chat_name, file_name, file_size, status, created_at, updated_at, document_id, source_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (jid, msg_id, chat_id, chat_name, file_name, file_size, status if status is not None else TASK_PENDING, now, now, document_id, source_id)
            )
            tid = cursor.lastrowid
            conn.commit()
            return tid
        finally:
            # [FIX-20261024-B-08] try/finally 确保异常路径连接不泄漏
            conn.close()


def add_tasks_batch(jid, records):
    """🚀 批量登记文件（一次事务写多条）。"""
    if not records:
        return 0
    with _write_lock:
        conn = _db_conn()
        try:
            now = _now()
            conn.executemany(
                "INSERT INTO tasks (jid, msg_id, chat_id, chat_name, file_name, file_size, status, created_at, updated_at, document_id, source_id) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (
                        jid, r["msg_id"], r["chat_id"], r.get("chat_name", ""),
                        r.get("file_name", ""), r.get("file_size", 0), TASK_PENDING,
                        now, now, r.get("document_id", ""), r.get("source_id", ""),
                    )
                    for r in records
                ],
            )
            conn.commit()
            return len(records)
        finally:
            # [FIX-20261024-B-08] try/finally 确保异常路径连接不泄漏
            conn.close()


    # ===================== 全局去重（document.id / photo.id） =====================
def _extract_media_id(media):
    """从媒体对象提取 Telegram 全局唯一 ID：
    - document 类（视频/文件/音频）→ document.id（同一文件转发到任何群 ID 不变）
    - photo 类（图片）→ photo.id
    提取失败返回 None（无 ID 时回退到旧的"同名同大小"本地文件检查）
    """
    try:
        if isinstance(media, types.MessageMediaDocument) and media.document:
            return str(media.document.id)
        if isinstance(media, types.MessageMediaPhoto) and media.photo:
            return str(media.photo.id)
    except Exception:
        pass
    return None


def is_media_downloaded(media_id, exclude_tid=None):
    """🚨 全局去重核心：该媒体ID是否已在任意任务中存在（已下载/下载中/待下载）。
    - 跨任务全局查询（不限 jid）→ 同一视频无论在收藏夹还是群里出现，都只下载一次
    - 排除 TASK_FAILED（下载失败允许重新下载重试）
    - 排除 TASK_SKIPPED（源已删除：该记录并未真实下载成功，不应占用去重名额，
      否则同一 document_id 在其他群仍可下载时会被误跳过 → 漏文件）
    - exclude_tid：排除当前记录自身（下载前检查时避免"查到自己刚登记的记录"误跳过）
    返回 True 表示应跳过（不再重复下载）
    """
    if not media_id:
        return False
    # [FIX-20261201-H-02] 连接改 try/finally 收口 + 异常留痕：
    #   原来 conn.close() 在 try 里，database is locked 之类的异常会漏连接；
    #   更麻烦的是 except 里静默 return False → 去重被当成"没下过" → 同一文件重复下载且日志无痕。
    conn = None
    try:
        conn = _db_conn()
        if exclude_tid is not None:
            row = conn.execute(
                "SELECT 1 FROM tasks WHERE document_id = ? AND status NOT IN (?, ?) AND tid != ? LIMIT 1",
                (media_id, TASK_FAILED, TASK_SKIPPED, exclude_tid)
            ).fetchone()
        else:
            row = conn.execute(
                "SELECT 1 FROM tasks WHERE document_id = ? AND status NOT IN (?, ?) LIMIT 1",
                (media_id, TASK_FAILED, TASK_SKIPPED)
            ).fetchone()
        return row is not None
    except Exception as e:
        logger.warning(f"⚠️ 去重查询失败（本次按未下载处理）media_id={media_id}: {e}")
        return False
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def update_task_document_id(tid, media_id):
    with _write_lock:
        """下载成功后把媒体ID写入任务记录（供全局去重查询）"""
        if not media_id:
            return
        # [FIX-20261201-H-02] 连接收口到 finally；写失败不再静默——
        #   写不进 document_id 会让后续 is_media_downloaded 查不到，导致同一文件重复下载。
        conn = None
        try:
            conn = _db_conn()
            conn.execute("UPDATE tasks SET document_id = ? WHERE tid = ?", (media_id, tid))
            conn.commit()
        except Exception as e:
            logger.warning(f"⚠️ 写 document_id 失败（去重将失效）tid={tid} media_id={media_id}: {e}")
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass


def update_task_status(tid, status, downloaded_bytes=None):
    # [FIX-20261201-I-02] 连接收口到 finally：本函数在下载过程中每 0.5s 被调一次，
    #   原来 conn.close() 写在 try 体里，`database is locked` 之类的异常会直接跳过 close
    #   并把异常抛给上层（上层又是 except: pass）→ 连接在异常展开期间一直占着 WAL 写锁。
    conn = None
    with _write_lock:
        try:
            conn = _db_conn()
            sets, vals = ["status = ?", "updated_at = ?"], [status, _now()]
            if downloaded_bytes is not None:
                sets.append("downloaded_bytes = ?")
                vals.append(downloaded_bytes)
            vals.append(tid)
            conn.execute(f"UPDATE tasks SET {', '.join(sets)} WHERE tid = ?", vals)
            conn.commit()
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass


_last_progress_err_ts = 0.0


def _persist_progress(tid, current):
    """在后台线程池中执行进度落库，避免 sqlite 同步 IO 阻塞事件循环。
    背景：下载大文件时 progress_cb 若直接调 update_task_status，
    会在事件循环线程里每 0.5s 做一次 connect/commit/close，
    阻塞 PTB 轮询导致命令全部无响应（pending update 堆积）。"""
    global _last_progress_err_ts
    try:
        update_task_status(tid, TASK_DOWNLOADING, downloaded_bytes=current)
    except Exception as e:
        # [FIX-20261201-I-03] 原来是 except: pass——进度落库失败界面就停住、日志一个字都没有。
        #   改成留痕，但 60s 节流：本函数每 0.5s 调一次，失败时不刷屏。
        now = time.time()
        if now - _last_progress_err_ts >= 60:
            _last_progress_err_ts = now
            logger.warning(
                f"⚠️ 下载进度落库失败（{type(e).__name__}: {e}），60s 内不再重复提示；"
                f"界面进度可能停滞，重启后进度会回退"
            )


def get_pending_tasks(jid):
    """获取任务中所有待下载的文件"""
    conn = _db_conn()
    try:
        rows = conn.execute("SELECT * FROM tasks WHERE jid = ? AND status = ? ORDER BY tid", (jid, TASK_PENDING)).fetchall()
    finally:
        # [FIX-20261208-A1] 查询异常也必须关连接，否则 WAL 下会持续漏连接
        conn.close()
    result = []
    for row in rows:
        result.append({
            "tid": row[0], "jid": row[1], "msg_id": row[2], "chat_id": row[3],
            "chat_name": row[4], "file_name": row[5], "file_size": row[6],
            "status": row[7], "downloaded_bytes": row[8]
        })
    return result


def get_job_stats(jid):
    """获取任务的文件统计（v1.2 含 skipped：已删除/无媒体）"""
    conn = _db_conn()
    try:
        total = conn.execute("SELECT COUNT(*) FROM tasks WHERE jid = ?", (jid,)).fetchone()[0]
        done = conn.execute("SELECT COUNT(*) FROM tasks WHERE jid = ? AND status = ?", (jid, TASK_DONE)).fetchone()[0]
        failed = conn.execute("SELECT COUNT(*) FROM tasks WHERE jid = ? AND status = ?", (jid, TASK_FAILED)).fetchone()[0]
        pending = conn.execute("SELECT COUNT(*) FROM tasks WHERE jid = ? AND status = ?", (jid, TASK_PENDING)).fetchone()[0]
        # ★ [FIX-20261213-B7] 补"下载中"计数：原统计只算 done/failed/pending/skipped，
        #   正在下载的文件不计入任何一项 → /dls 出现「总计 2 / 已完成 0 / 待下载 0 / 已删除 1」对不上账。
        downloading = conn.execute("SELECT COUNT(*) FROM tasks WHERE jid = ? AND status = ?", (jid, TASK_DOWNLOADING)).fetchone()[0]
        skipped = conn.execute("SELECT COUNT(*) FROM tasks WHERE jid = ? AND status IN (?, ?)", (jid, TASK_SKIPPED, TASK_DUP_SKIP)).fetchone()[0]
        dup_skip = conn.execute("SELECT COUNT(*) FROM tasks WHERE jid = ? AND status = ?", (jid, TASK_DUP_SKIP)).fetchone()[0]
    finally:
        # [FIX-20261208-A1] 同上：统计查询异常也要关连接
        conn.close()
    return {"total": total, "done": done, "failed": failed, "pending": pending,
            "downloading": downloading, "skipped": skipped, "dup_skip": dup_skip}


# ===================== 展示工具 =====================
def format_size(size_bytes):
    if size_bytes <= 0: return "0 B"
    for unit in ['B', 'KB', 'MB', 'GB']:
        if size_bytes < 1024: return f"{size_bytes:.1f} {unit}"
        size_bytes /= 1024
    return f"{size_bytes:.1f} TB"


# ===================== 任务展示工具（任务管理插件与下载插件共用） =====================
# 纯展示映射，无业务逻辑。从 features/downloader/mt_downloader.py 搬入，
# 供独立插件 features/task_mgr/task_manager.py 使用（插件不得互 import）。
def status_text(status):
    return {
        JOB_PENDING: "⏳ 待扫描",
        JOB_SCANNING: "🔍 扫描中",
        JOB_WAIT_DL: "📥 待下载",
        JOB_DOWNLOADING: "⬇️ 下载中",
        JOB_DONE: "✅ 已完成",
        JOB_PAUSED: "⏸ 已暂停",
        JOB_CANCELLED: "❌ 已取消",
        JOB_LISTENING: "🔁 监听中",
    }.get(status, "未知")

def type_text(job_type):
    return {"auto": "自动下载", "channel": "频道下载", "saved": "收藏夹", "watch": "群监听"}.get(job_type, job_type)

def format_speed(bytes_per_sec):
    if bytes_per_sec <= 0: return "0 B/s"
    for unit in ['B/s', 'KB/s', 'MB/s', 'GB/s']:
        if bytes_per_sec < 1024: return f"{bytes_per_sec:.1f} {unit}"
        bytes_per_sec /= 1024
    return f"{bytes_per_sec:.1f} TB/s"


# ===================== 系统状态表（core 统一管理，不依赖 gfiles） =====================
# 原来在 features/gfiles/db.py 的 set_status，下沉到 core，避免 launcher.py 反向 import 插件。
SYSTEM_STATUS_DB = os.path.join(DATA_DIR, "system_status.db")


# [FIX-20261201-F] 已确认开启 WAL 的库路径缓存：journal_mode 是库级持久属性，
#   每个连接都跑一次 PRAGMA journal_mode=WAL 会在并发时反复抢库锁（look.db 被 web 前台高频调用），
#   偶发 database is locked 时 query_db 会静默返回 []（页面空数据，难查）。改为每库只设一次。
_WAL_READY = set()


def _ensure_wal(conn, path):
    """首次连接某库时开 WAL，之后同进程内不再重复执行"""
    if path in _WAL_READY:
        return
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        _WAL_READY.add(path)
    except Exception as e:
        # [FIX-20261205-P-02] 开 WAL 失败留痕：退化成 rollback 模式后并发读写会频繁 locked
        logger.warning(f"⚠️ 开启 WAL 失败（并发性能下降）{path}: {e}")


def _system_status_conn():
    """连接系统状态库（WAL + busy_timeout）。"""
    os.makedirs(DATA_DIR, exist_ok=True)
    conn = sqlite3.connect(SYSTEM_STATUS_DB, timeout=10)
    _ensure_wal(conn, SYSTEM_STATUS_DB)
    try:
        conn.execute("PRAGMA busy_timeout=5000")
    except Exception:
        pass
    return conn


def set_system_status(key, value):
    """写入系统状态键值（如 mtproto_status）。表不存在自动建。"""
    conn = None
    try:
        conn = _system_status_conn()
        conn.execute(
            "CREATE TABLE IF NOT EXISTS system_status (key TEXT PRIMARY KEY, value TEXT, updated_at TEXT)"
        )
        conn.execute(
            "INSERT OR REPLACE INTO system_status(key, value, updated_at) VALUES(?,?,?)",
            (key, value, datetime.now().strftime("%Y-%m-%d %H:%M:%S")),
        )
        conn.commit()
    except Exception as e:
        logger.warning(f"写系统状态失败 {key}: {e}")
    finally:
        # [FIX-20261201-H-02] 异常路径也要关连接
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


# ===================== look.db（公共前台：web请求队列） =====================

def _look_db_conn():
    """连接 look.db（WAL + busy_timeout + 自动建目录）。
    公共前台：所有插件都可以用这个连接写web请求工单。"""
    os.makedirs(os.path.dirname(LOOK_DB_PATH), exist_ok=True)
    conn = sqlite3.connect(LOOK_DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    _ensure_wal(conn, LOOK_DB_PATH)
    try:
        conn.execute("PRAGMA busy_timeout=8000")
        conn.execute("PRAGMA synchronous=NORMAL")
    except Exception:
        pass
    return conn


def query_db(sql, params=()):
    """通用查询 look.db（web_requests / dialogs 表）。返回 dict 行列表；异常/无表返回 []。
    所有插件共用，不依赖gfiles插件。"""
    conn = None
    try:
        conn = _look_db_conn()
        rows = conn.execute(sql, params).fetchall()
        return [dict(r) for r in rows]
    except Exception as e:
        # [FIX-20261201-H-02] 原来静默返回 []，页面空数据无迹可查；异常路径同时漏连接
        logger.warning(f"⚠️ look.db 查询失败: {e}")
        return []
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
