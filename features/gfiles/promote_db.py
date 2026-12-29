#openbot\features\gfiles\promote_db.py
"""推广转发插件专属库（download/promote.db）：promote_configs + promote_tasks

符合项目约定："插件专属表由插件自建，core 不感知"；重置数据仍删 download/ 全清。
- promote_configs : web 上保存的转发配置（可多条并存，含开关/自动监听/推广插入）
- promote_tasks   : 每次执行记录（web 显示进度/结果；status=0 待处理由 bot 轮询领取）
并发说明：web_server 与 main 是两个进程，都读写本库 → WAL + busy_timeout + 写操作 try/finally 关连接，避免 database is locked / 残留写锁。
"""
import os
import sqlite3
import threading
import time
from datetime import datetime

# [FIX-20261024-D-15] 已删除死常量 BASE_DIR（0 使用）
from core.database import DATA_DIR
DB_PATH = os.path.join(DATA_DIR, "promote.db")


def _conn():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    c = sqlite3.connect(DB_PATH, timeout=30)
    c.row_factory = sqlite3.Row
    try:
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("PRAGMA busy_timeout=8000")
        c.execute("PRAGMA synchronous=NORMAL")
    except Exception:
        pass
    return c


# [FIX-20261213-A4] 本文件 48 个读写函数都在开头调 init_db()，而 init_db 每次新开连接、
#   跑一遍 PRAGMA WAL + 十余条 CREATE/ALTER，还从不关连接（每次泄漏一个 sqlite 连接）。
#   十万任务的热路径上就是十万次建表 + 十万个句柄。改成进程内只真正执行一次、且必关连接。
_inited = False
_init_lock = threading.Lock()


def init_db():
    """建表（幂等；进程内只真正执行一次，失败不置标志以便下次重试）"""
    global _inited
    if _inited:
        return
    with _init_lock:
        if _inited:
            return
        _init_db_once()


def _init_db_once():
    """真正的建表动作：只由 init_db 在首次调用时执行（保留原 DDL 与补列逻辑不动）"""
    global _inited
    conn = _conn()
    try:
        conn.execute("""CREATE TABLE IF NOT EXISTS promote_configs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT DEFAULT '',
            src_chat_id INTEGER NOT NULL,
            dst_chat_id INTEGER NOT NULL,
            filters TEXT DEFAULT 'all',
            caption_mode INTEGER DEFAULT 0,
            custom_text TEXT DEFAULT '',
            tag INTEGER DEFAULT 0,
            promo_every INTEGER DEFAULT 0,
            promo_mode INTEGER DEFAULT 0,
            promo_src_chat_id INTEGER,
            promo_msg_id INTEGER,
            promo_text TEXT DEFAULT '',
            auto_listen INTEGER DEFAULT 0,
            relay_download INTEGER DEFAULT 0,
            enabled INTEGER DEFAULT 0,
            send_by TEXT DEFAULT 'user',
            created_at TEXT,
            updated_at TEXT
        )""")
        conn.execute("""CREATE TABLE IF NOT EXISTS promote_tasks (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            cfg_id INTEGER,
            status INTEGER DEFAULT 0,
            processed INTEGER DEFAULT 0,
            success INTEGER DEFAULT 0,
            success_files INTEGER DEFAULT 0,
            failed INTEGER DEFAULT 0,
            skipped INTEGER DEFAULT 0,
            total INTEGER DEFAULT 0,
            result TEXT DEFAULT '',
            error TEXT DEFAULT '',
            filters TEXT DEFAULT 'all',
            msg_ids TEXT DEFAULT '',
            caption_mode INTEGER DEFAULT 0,
            custom_text TEXT DEFAULT '',
            tag INTEGER DEFAULT 0,
            album INTEGER DEFAULT 1,
            relay INTEGER DEFAULT 0,
            type TEXT DEFAULT 'forward',
            src_task_id INTEGER,
            src_chat_id INTEGER,
            dst_chat_id INTEGER,
            send_by TEXT DEFAULT 'user',
            created_at TEXT,
            updated_at TEXT
        )""")
        conn.execute("""CREATE TABLE IF NOT EXISTS promote_sends (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            task_id INTEGER NOT NULL,
            src_chat_id INTEGER,
            src_msg_id INTEGER,
            dst_chat_id INTEGER NOT NULL,
            dst_msg_id INTEGER NOT NULL,
            kind TEXT DEFAULT 'file',
            created_at TEXT
        )""")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_sends_task ON promote_sends(task_id)")
        conn.execute("""CREATE TABLE IF NOT EXISTS promote_skip_fail (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            task_id INTEGER NOT NULL,
            src_chat_id INTEGER,
            src_msg_id INTEGER,
            kind TEXT DEFAULT 'skip',
            reason TEXT DEFAULT '',
            src_name TEXT DEFAULT '',
            src_size INTEGER DEFAULT 0,
            dst_msg_id INTEGER DEFAULT 0,
            created_at TEXT
        )""")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_skipfail_task ON promote_skip_fail(task_id)")
        conn.execute("""CREATE TABLE IF NOT EXISTS auto_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            cfg_id INTEGER NOT NULL,
            src_chat_id INTEGER,
            src_msg_id INTEGER,
            dst_chat_id INTEGER,
            result TEXT DEFAULT 'success',
            reason TEXT DEFAULT '',
            created_at TEXT
        )""")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_autologs_cfg ON auto_logs(cfg_id)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_autologs_time ON auto_logs(created_at)")
        _migrate(conn)
        conn.commit()
        _inited = True
    except Exception:
        pass
    finally:
        try:
            conn.close()
        except Exception:
            pass


def _migrate(conn):
    """老库补列（幂等）：promote_configs.tag/relay_download、promote_tasks.caption_mode/custom_text/tag/relay"""
    try:
        cols = {r["name"] for r in conn.execute("PRAGMA table_info(promote_configs)")}
        if "album" not in cols:
            conn.execute("ALTER TABLE promote_configs ADD COLUMN album INTEGER DEFAULT 1")
        if "tag" not in cols:
            conn.execute("ALTER TABLE promote_configs ADD COLUMN tag INTEGER DEFAULT 0")
        if "relay_download" not in cols:
            conn.execute("ALTER TABLE promote_configs ADD COLUMN relay_download INTEGER DEFAULT 0")
        if "filename" not in cols:
            conn.execute("ALTER TABLE promote_configs ADD COLUMN filename INTEGER DEFAULT 0")
        if "auto_count" not in cols:
            conn.execute("ALTER TABLE promote_configs ADD COLUMN auto_count INTEGER DEFAULT 0")
        if "batch_size" not in cols:
            conn.execute("ALTER TABLE promote_configs ADD COLUMN batch_size INTEGER DEFAULT 100")
        if "wait_sec" not in cols:
            conn.execute("ALTER TABLE promote_configs ADD COLUMN wait_sec INTEGER DEFAULT 5")
        if "rand_sec" not in cols:
            conn.execute("ALTER TABLE promote_configs ADD COLUMN rand_sec INTEGER DEFAULT 3")
        if "send_by" not in cols:
            conn.execute("ALTER TABLE promote_configs ADD COLUMN send_by TEXT DEFAULT 'user'")
        if "skip_dup" not in cols:
            conn.execute("ALTER TABLE promote_configs ADD COLUMN skip_dup INTEGER DEFAULT 0")
        if "start_scan" not in cols:
            conn.execute("ALTER TABLE promote_configs ADD COLUMN start_scan INTEGER DEFAULT 1")
        if "last_scan" not in cols:
            conn.execute("ALTER TABLE promote_configs ADD COLUMN last_scan INTEGER DEFAULT 0")
        # 🆕 目标群查重：发送前比对"目标群是否已有该文件"（默认开启，扫描条数默认 300）
        if "dst_dedup" not in cols:
            conn.execute("ALTER TABLE promote_configs ADD COLUMN dst_dedup INTEGER DEFAULT 1")
        if "dst_scan_limit" not in cols:
            conn.execute("ALTER TABLE promote_configs ADD COLUMN dst_scan_limit INTEGER DEFAULT 300")
        # 续扫游标（旧端）：来源群"已扫到的最旧 msg_id"，下次从这里继续往更旧扫，不再从最新重扫
        if "scan_offset_id" not in cols:
            conn.execute("ALTER TABLE promote_configs ADD COLUMN scan_offset_id INTEGER DEFAULT 0")
        # 已转发文件去重表：cfg_id+src_chat_id+dst_chat_id+doc_id 唯一（文件ID去重）
        # [FIX-20261227-C6] 加 dst 维度：原来不含目标群，换新目标群时老群的成功指纹会把
        # 整批文件误判成"已转过"，新群一条都收不到。历史行按所属 cfg 的 dst_chat_id 回填。
        conn.execute("""CREATE TABLE IF NOT EXISTS promote_dup (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            cfg_id INTEGER NOT NULL,
            src_chat_id INTEGER NOT NULL,
            dst_chat_id INTEGER DEFAULT 0,
            doc_id INTEGER NOT NULL,
            created_at TEXT
        )""")
        _dcols = {r["name"] for r in conn.execute("PRAGMA table_info(promote_dup)")}
        if "dst_chat_id" not in _dcols:
            conn.execute("ALTER TABLE promote_dup ADD COLUMN dst_chat_id INTEGER DEFAULT 0")
            try:
                conn.execute("""UPDATE promote_dup SET dst_chat_id=COALESCE(
                    (SELECT c.dst_chat_id FROM promote_configs c WHERE c.id=promote_dup.cfg_id), 0)
                    WHERE dst_chat_id IS NULL OR dst_chat_id=0""")
            except Exception:
                pass
        conn.execute("DROP INDEX IF EXISTS idx_dup_key")
        conn.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_dup_key_dst ON promote_dup(cfg_id, src_chat_id, dst_chat_id, doc_id)")
        tcols = {r["name"] for r in conn.execute("PRAGMA table_info(promote_tasks)")}
        if "send_by" not in tcols:
            conn.execute("ALTER TABLE promote_tasks ADD COLUMN send_by TEXT DEFAULT 'user'")
        if "success_files" not in tcols:
            conn.execute("ALTER TABLE promote_tasks ADD COLUMN success_files INTEGER DEFAULT 0")
        if "caption_mode" not in tcols:
            conn.execute("ALTER TABLE promote_tasks ADD COLUMN caption_mode INTEGER DEFAULT 0")
        if "custom_text" not in tcols:
            conn.execute("ALTER TABLE promote_tasks ADD COLUMN custom_text TEXT DEFAULT ''")
        if "tag" not in tcols:
            conn.execute("ALTER TABLE promote_tasks ADD COLUMN tag INTEGER DEFAULT 0")
        if "album" not in tcols:
            conn.execute("ALTER TABLE promote_tasks ADD COLUMN album INTEGER DEFAULT 1")
        if "relay" not in tcols:
            conn.execute("ALTER TABLE promote_tasks ADD COLUMN relay INTEGER DEFAULT 0")
        if "type" not in tcols:
            conn.execute("ALTER TABLE promote_tasks ADD COLUMN type TEXT DEFAULT 'forward'")
        if "src_task_id" not in tcols:
            conn.execute("ALTER TABLE promote_tasks ADD COLUMN src_task_id INTEGER")
        # [FIX-20261115-SF] 跳过/失败明细补列：文件名、大小、目标群已有那条的 msg_id（详情页做链接用）
        sfcols = {r["name"] for r in conn.execute("PRAGMA table_info(promote_skip_fail)")}
        if "src_name" not in sfcols:
            conn.execute("ALTER TABLE promote_skip_fail ADD COLUMN src_name TEXT DEFAULT ''")
        if "src_size" not in sfcols:
            conn.execute("ALTER TABLE promote_skip_fail ADD COLUMN src_size INTEGER DEFAULT 0")
        if "dst_msg_id" not in sfcols:
            conn.execute("ALTER TABLE promote_skip_fail ADD COLUMN dst_msg_id INTEGER DEFAULT 0")
        # 架构重构·修复历史bug：promote_tasks 缺 filename/batch_size/wait_sec/rand_sec
        if "filename" not in tcols:
            conn.execute("ALTER TABLE promote_tasks ADD COLUMN filename INTEGER DEFAULT 0")
        if "batch_size" not in tcols:
            conn.execute("ALTER TABLE promote_tasks ADD COLUMN batch_size INTEGER DEFAULT 100")
        if "wait_sec" not in tcols:
            conn.execute("ALTER TABLE promote_tasks ADD COLUMN wait_sec INTEGER DEFAULT 5")
        if "rand_sec" not in tcols:
            conn.execute("ALTER TABLE promote_tasks ADD COLUMN rand_sec INTEGER DEFAULT 3")
        # 分批自动休息（2026-10-12）：每批 batch_min~batch_max 条 → 休息 rest_min~rest_max 分钟，循环直到转完，不截断总量。
        # 默认 0 = 未设，执行时用 .env 全局默认（PROMOTE_BATCH_MIN/MAX、PROMOTE_REST_MIN/MAX）。
        if "batch_min" not in tcols:
            conn.execute("ALTER TABLE promote_tasks ADD COLUMN batch_min INTEGER DEFAULT 0")
        if "batch_max" not in tcols:
            conn.execute("ALTER TABLE promote_tasks ADD COLUMN batch_max INTEGER DEFAULT 0")
        if "rest_min" not in tcols:
            conn.execute("ALTER TABLE promote_tasks ADD COLUMN rest_min INTEGER DEFAULT 0")
        if "rest_max" not in tcols:
            conn.execute("ALTER TABLE promote_tasks ADD COLUMN rest_max INTEGER DEFAULT 0")
        # 条件选择模式：多来源/多目标(逗号分隔)、执行模式(A直接开始/B先建索引/C全量扫描)、动作(forward/download)、推广插入参数
        if "src_ids" not in tcols:
            conn.execute("ALTER TABLE promote_tasks ADD COLUMN src_ids TEXT DEFAULT ''")
        if "dst_ids" not in tcols:
            conn.execute("ALTER TABLE promote_tasks ADD COLUMN dst_ids TEXT DEFAULT ''")
        if "exec_mode" not in tcols:
            conn.execute("ALTER TABLE promote_tasks ADD COLUMN exec_mode TEXT DEFAULT 'A'")
        if "action" not in tcols:
            conn.execute("ALTER TABLE promote_tasks ADD COLUMN action TEXT DEFAULT 'forward'")
        if "promo_every" not in tcols:
            conn.execute("ALTER TABLE promote_tasks ADD COLUMN promo_every INTEGER DEFAULT 0")
        if "promo_text" not in tcols:
            conn.execute("ALTER TABLE promote_tasks ADD COLUMN promo_text TEXT DEFAULT ''")
        conn.commit()
    except Exception:
        pass


def _now():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def list_configs():
    init_db()
    conn = _conn()
    try:
        return [dict(r) for r in conn.execute("SELECT * FROM promote_configs ORDER BY id DESC").fetchall()]
    finally:
        conn.close()


def get_config(cfg_id):
    init_db()
    conn = _conn()
    try:
        r = conn.execute("SELECT * FROM promote_configs WHERE id=?", (cfg_id,)).fetchone()
        return dict(r) if r else None
    finally:
        conn.close()


def save_config(data):
    """新增或更新配置，返回 cfg_id"""
    init_db()
    conn = _conn()
    try:
        now = _now()
        fields = ("name", "src_chat_id", "dst_chat_id", "filters", "caption_mode",
                  "custom_text", "tag", "album", "promo_every", "promo_mode", "promo_src_chat_id",
                  "promo_msg_id", "promo_text", "auto_listen", "relay_download", "enabled",
                  "filename", "batch_size", "wait_sec", "rand_sec", "send_by", "skip_dup", "start_scan")

        def _v(k):
            v = data.get(k)
            if v is None:
                return v
            if k in ("src_chat_id", "dst_chat_id", "promo_src_chat_id", "promo_msg_id"):
                try:
                    return int(v)
                except (TypeError, ValueError):
                    return None
            if k in ("promo_every",):
                try:
                    return max(0, int(v))
                except (TypeError, ValueError):
                    return 0
            if k in ("caption_mode", "promo_mode"):
                try:
                    return int(v)
                except (TypeError, ValueError):
                    return 0
            if k in ("auto_listen", "enabled", "tag", "album", "relay_download", "filename"):
                return 1 if str(v) in ("1", "true", "True", "on") else 0
            if k in ("batch_size", "wait_sec", "rand_sec"):
                try:
                    return max(0, int(v))
                except (TypeError, ValueError):
                    return 100 if k == "batch_size" else (5 if k == "wait_sec" else 3)
            if k == "send_by":
                return "bot" if str(v) in ("bot", "Bot", "BOT") else "user"
            if k == "skip_dup":
                return 1 if v in (1, "1", True, "true", "True", "on") else 0
            if k == "start_scan":
                return 1 if str(v) in ("1", "true", "True", "on") else 0
            return str(v) if v is not None else ""

        cfg_id = data.get("id")
        if cfg_id:
            sets = ", ".join("%s=?" % k for k in fields) + ", updated_at=?"
            vals = [_v(k) for k in fields] + [now]
            conn.execute("UPDATE promote_configs SET %s WHERE id=?" % sets, vals + [int(cfg_id)])
        else:
            cols = ", ".join(fields + ("created_at", "updated_at"))
            ph = ", ".join("?" * (len(fields) + 2))
            conn.execute(
                "INSERT INTO promote_configs (%s) VALUES (%s)" % (cols, ph),
                [_v(k) for k in fields] + [now, now],
            )
            cfg_id = conn.execute("SELECT last_insert_rowid() AS i").fetchone()["i"]
        # 🆕 目标群查重开关/扫描条数：只在显式传入时更新（老 web 表单不带这两个键，避免被刷成 NULL）
        _opt = {}
        if "dst_dedup" in data and data.get("dst_dedup") is not None:
            _opt["dst_dedup"] = 1 if str(data.get("dst_dedup")) in ("1", "true", "True", "on") else 0
        if "dst_scan_limit" in data and data.get("dst_scan_limit") is not None:
            try:
                _opt["dst_scan_limit"] = max(10, min(5000, int(data.get("dst_scan_limit"))))
            except (TypeError, ValueError):
                _opt["dst_scan_limit"] = 300
        if _opt:
            _sets = ", ".join("%s=?" % k for k in _opt) + ", updated_at=?"
            conn.execute("UPDATE promote_configs SET %s WHERE id=?" % _sets,
                         list(_opt.values()) + [now, int(cfg_id)])
        conn.commit()
        return cfg_id
    finally:
        conn.close()


def delete_config(cfg_id):
    init_db()
    conn = _conn()
    try:
        conn.execute("DELETE FROM promote_configs WHERE id=?", (cfg_id,))
        conn.commit()
    finally:
        conn.close()


def create_task(cfg_id, src_chat_id, dst_chat_id, filters="all", msg_ids="",
                caption_mode=0, custom_text="", tag=0, album=1, task_type="forward", src_task_id=None, relay=0, filename=0, batch_size=100, wait_sec=5, rand_sec=3, send_by="user",
                src_ids="", dst_ids="", exec_mode="A", action="forward", promo_every=0, promo_text="",
                batch_min=0, batch_max=0, rest_min=0, rest_max=0):
    """创建转发/撤回任务，返回 tid（勾选直转任务 cfg_id=0 时 caption/标签参数存任务行；album=1 媒体组聚合发送；relay=1 无转发权限下载后上传；send_by=user/bot 指定发送执行者）。
    条件选择模式：src_ids/dst_ids=多来源/多目标逗号分隔；exec_mode=A/B/C；action=forward/download；promo_every/promo_text=推广插入。
    分批自动休息（2026-10-12）：batch_min/batch_max=每批条数随机范围，rest_min/rest_max=休息分钟随机范围（0=未设，执行时用 .env 全局默认）。"""
    init_db()
    conn = _conn()
    try:
        now = _now()
        conn.execute(
            "INSERT INTO promote_tasks (cfg_id, status, filters, msg_ids, caption_mode, custom_text, tag, album, relay, filename, batch_size, wait_sec, rand_sec, send_by, type, src_task_id, src_chat_id, dst_chat_id, src_ids, dst_ids, exec_mode, action, promo_every, promo_text, batch_min, batch_max, rest_min, rest_max, created_at, updated_at) "
            "VALUES (?, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (cfg_id, filters, msg_ids, int(caption_mode or 0), custom_text or "",
             1 if tag else 0, 1 if album else 0, 1 if relay else 0, 1 if filename else 0, int(batch_size), int(wait_sec), int(rand_sec), "bot" if str(send_by) in ("bot", "Bot", "BOT") else "user", task_type or "forward", src_task_id, src_chat_id, dst_chat_id, src_ids or "", dst_ids or "", exec_mode or "A", action or "forward", int(promo_every or 0), promo_text or "",
             int(batch_min or 0), int(batch_max or 0), int(rest_min or 0), int(rest_max or 0), now, now),
        )
        tid = conn.execute("SELECT last_insert_rowid() AS i").fetchone()["i"]
        conn.commit()
        # 架构重构：建任务后立即触发执行（非轮询：有任务就执行）
        try:
            from features.gfiles import context as _ctx
            _ctx.trigger()
        except Exception:
            pass
        return tid
    finally:
        conn.close()


def get_task(tid):
    init_db()
    conn = _conn()
    try:
        r = conn.execute("SELECT * FROM promote_tasks WHERE id=?", (tid,)).fetchone()
        return dict(r) if r else None
    finally:
        conn.close()


def list_pending_tasks(limit=3):
    """待处理任务（status=0），按 id 升序"""
    init_db()
    conn = _conn()
    try:
        rows = conn.execute(
            "SELECT id, cfg_id, src_chat_id, dst_chat_id, filters, msg_ids, type, src_task_id, tag, album, relay, filename, caption_mode, custom_text FROM promote_tasks "
            "WHERE status=0 ORDER BY id ASC LIMIT ?", (limit,)).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def claim_task(tid):
    """[FIX-20261212-R1] 原子认领：只有 status 还是 0 才能置 1，返回是否抢到。
    原实现 list_pending_tasks() 批量取 3 条后逐条无条件 UPDATE，
    两条 drain 同时跑会把同一个转发任务交给两个执行器。"""
    init_db()
    conn = _conn()
    try:
        cur = conn.execute(
            "UPDATE promote_tasks SET status=1, result=?, updated_at=? WHERE id=? AND status=0",
            ("准备中", _now(), tid),
        )
        conn.commit()
        return cur.rowcount == 1
    finally:
        conn.close()


def list_tasks(limit=30):
    init_db()
    conn = _conn()
    try:
        rows = conn.execute(
            "SELECT * FROM promote_tasks ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def update_task_progress(tid, **kw):
    """更新任务进度/结果（status/processed/success/failed/skipped/total/result/error）"""
    init_db()
    conn = _conn()
    try:
        if kw:
            sets = ", ".join("%s=?" % k for k in kw) + ", updated_at=?"
            vals = list(kw.values()) + [_now()]
            conn.execute("UPDATE promote_tasks SET %s WHERE id=?" % sets, vals + [tid])
            conn.commit()
    finally:
        conn.close()


def append_task_error(tid, line, max_lines=20):
    """[FIX-20261228-S1] 往任务的「错误」栏追加一行问题（有几条放几条，一行一条）。

    只写 error 列，**不动 updated_at**：看门狗靠 updated_at 计时，
    写错误明细如果顺带刷新时间戳，会把自己的计时清零、第二级判死永远等不到。
    """
    line = (line or "").strip()
    if not line:
        return
    init_db()
    conn = _conn()
    try:
        row = conn.execute("SELECT error FROM promote_tasks WHERE id=?", (tid,)).fetchone()
        old = (row[0] if row and row[0] else "") or ""
        lines = [x for x in old.split("\n") if x.strip()]
        if line in lines:
            return
        lines.append(line)
        lines = lines[-max_lines:]
        conn.execute("UPDATE promote_tasks SET error=? WHERE id=?", ("\n".join(lines), tid))
        conn.commit()
    finally:
        conn.close()


def stop_task(tid):
    """请求停止（status=4），由执行器在下一批检查点生效"""
    update_task_progress(tid, status=4, result="已请求停止")



def record_sends(task_id, sends):
    """记录转发成功发送的目标群消息：sends=[(src_chat_id, src_msg_id, dst_chat_id, dst_msg_id, kind), ...]"""
    if not sends:
        return
    init_db()
    conn = _conn()

    def _i(x):
        # 防御：对象（Telethon Message 等）取其 id，其余强制 int，失败返回 None
        try:
            if x is None:
                return None
            if isinstance(x, int):
                return x
            v = getattr(x, "id", x)
            return int(v) if v is not None else None
        except Exception:
            return None

    try:
        now = _now()
        conn.executemany(
            "INSERT INTO promote_sends (task_id, src_chat_id, src_msg_id, dst_chat_id, dst_msg_id, kind, created_at) "
            "VALUES (?,?,?,?,?,?,?)",
            [(_i(task_id), _i(s[0]), _i(s[1]), _i(s[2]), _i(s[3]), s[4] or "file", now) for s in sends],
        )
        conn.commit()
    finally:
        conn.close()


def get_sends_by_task(task_id):
    """某任务的全部发送记录（撤回用）"""
    init_db()
    conn = _conn()
    try:
        rows = conn.execute(
            "SELECT * FROM promote_sends WHERE task_id=? ORDER BY id ASC", (task_id,)).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def count_sends_by_task(task_id):
    """某任务已发送条数（任务列表显示用）"""
    init_db()
    conn = _conn()
    try:
        r = conn.execute("SELECT COUNT(*) AS c FROM promote_sends WHERE task_id=?", (task_id,)).fetchone()
        return r["c"] if r else 0
    finally:
        conn.close()


def record_skip_fail(task_id, rows):
    """记录跳过/失败明细。rows: [(src_chat_id, src_msg_id, kind, reason), ...]
    kind: 'skip'/'fail'。已存在同 (task_id, src_msg_id, kind) 的跳过记录不重复插（幂等）。"""
    init_db()
    conn = _conn()
    try:
        now = _now()
        existing = set()
        for r in conn.execute(
            "SELECT src_msg_id, kind FROM promote_skip_fail WHERE task_id=?", (task_id,)).fetchall():
            existing.add((r["src_msg_id"], r["kind"]))
        todo = []
        for row in rows:
            # [FIX-20261115-SF] 兼容旧 4 元组，新增 (src_chat, src_msg, kind, reason, name, size, dst_msg)
            src_chat_id, src_msg_id, kind, reason = row[0], row[1], row[2], row[3]
            name = row[4] if len(row) > 4 else ""
            size = row[5] if len(row) > 5 else 0
            dst_msg_id = row[6] if len(row) > 6 else 0
            if src_msg_id is None:
                continue
            if (src_msg_id, kind) in existing:
                continue
            todo.append((task_id, src_chat_id, src_msg_id, kind, reason or "",
                         name or "", int(size or 0), int(dst_msg_id or 0), now))
            existing.add((src_msg_id, kind))
        if todo:
            conn.executemany(
                "INSERT INTO promote_skip_fail "
                "(task_id, src_chat_id, src_msg_id, kind, reason, src_name, src_size, dst_msg_id, created_at) "
                "VALUES (?,?,?,?,?,?,?,?,?)", todo)
            conn.commit()
    finally:
        conn.close()


def get_skip_fail_by_task(task_id):
    """某任务的跳过/失败明细列表"""
    init_db()
    conn = _conn()
    try:
        rows = conn.execute(
            "SELECT * FROM promote_skip_fail WHERE task_id=? ORDER BY id ASC", (task_id,)).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def remove_skip_fail(task_id, src_msg_id, kind=None):
    """重试成功后移除某条明细（kind 可限定 skip/fail，None=全部移除该 msg）"""
    init_db()
    conn = _conn()
    try:
        if kind:
            conn.execute(
                "DELETE FROM promote_skip_fail WHERE task_id=? AND src_msg_id=? AND kind=?",
                (task_id, src_msg_id, kind))
        else:
            conn.execute(
                "DELETE FROM promote_skip_fail WHERE task_id=? AND src_msg_id=?",
                (task_id, src_msg_id))
        conn.commit()
    finally:
        conn.close()


def retry_task(tid):
    """重试：直接把原任务状态改回0，从上次断点继续跑，不新建任务"""
    init_db()
    conn = _conn()
    try:
        r = conn.execute("SELECT * FROM promote_tasks WHERE id=?", (tid,)).fetchone()
        if not r:
            return None
        now = _now()
        # 直接把原任务状态改回0，保留processed进度，从上次位置继续
        conn.execute(
            "UPDATE promote_tasks SET status=0, updated_at=? WHERE id=?",
            (now, tid)
        )
        conn.commit()
        return tid
    finally:
        conn.close()


def delete_task(tid):
    """删除任务记录（连同发送记录）"""
    init_db()
    conn = _conn()
    try:
        conn.execute("DELETE FROM promote_sends WHERE task_id=?", (tid,))
        conn.execute("DELETE FROM promote_tasks WHERE id=?", (tid,))
        conn.commit()
    finally:
        conn.close()


# ===================== 自动推广转发规则（复用 promote_configs，auto_listen=1） =====================

def list_auto_rules():
    """列出自动推广转发规则（auto_listen=1 的配置），a→b 唯一"""
    init_db()
    conn = _conn()
    try:
        return [dict(r) for r in conn.execute(
            "SELECT * FROM promote_configs WHERE auto_listen=1 ORDER BY id DESC").fetchall()]
    finally:
        conn.close()


def find_auto_rule(src, dst):
    """按 来源+目标 查规则（唯一校验用）"""
    init_db()
    conn = _conn()
    try:
        r = conn.execute(
            "SELECT * FROM promote_configs WHERE auto_listen=1 AND src_chat_id=? AND dst_chat_id=?",
            (int(src), int(dst))).fetchone()
        return dict(r) if r else None
    finally:
        conn.close()


def inc_auto_count(cfg_id):
    """自动推广转发成功转发计数 +1"""
    init_db()
    conn = _conn()
    try:
        conn.execute("UPDATE promote_configs SET auto_count = COALESCE(auto_count,0)+1 WHERE id=?", (cfg_id,))
        conn.commit()
    finally:
        conn.close()


def reset_auto_count(cfg_id):
    """重置某规则已转计数"""
    init_db()
    conn = _conn()
    try:
        conn.execute("UPDATE promote_configs SET auto_count=0 WHERE id=?", (cfg_id,))
        conn.commit()
    finally:
        conn.close()


def add_auto_log(cfg_id, src_chat_id, src_msg_id, dst_chat_id, result="success", reason=""):
    """记录一条自动转发结果（成功/失败/跳过），供自动转发页详情定位"""
    init_db()
    conn = _conn()
    try:
        conn.execute(
            "INSERT INTO auto_logs (cfg_id, src_chat_id, src_msg_id, dst_chat_id, result, reason, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (cfg_id, src_chat_id, src_msg_id, dst_chat_id, result, reason or "", _now()))
        conn.commit()
    finally:
        conn.close()


def list_auto_logs(limit=200, cfg_id=None, result=None):
    """列出自动转发记录（可按规则号/结果过滤），按时间倒序"""
    init_db()
    conn = _conn()
    try:
        sql = "SELECT * FROM auto_logs"
        cond, args = [], []
        if cfg_id:
            cond.append("cfg_id=?"); args.append(cfg_id)
        if result:
            cond.append("result=?"); args.append(result)
        if cond:
            sql += " WHERE " + " AND ".join(cond)
        sql += " ORDER BY id DESC LIMIT ?"
        args.append(int(limit))
        rows = [dict(r) for r in conn.execute(sql, args).fetchall()]
        return rows
    finally:
        conn.close()


def clear_auto_logs(cfg_id=None):
    """清空自动转发记录（可按规则号）"""
    init_db()
    conn = _conn()
    try:
        if cfg_id:
            conn.execute("DELETE FROM auto_logs WHERE cfg_id=?", (cfg_id,))
        else:
            conn.execute("DELETE FROM auto_logs")
        conn.commit()
    finally:
        conn.close()


def set_config_state(cfg_id, enabled):
    """只更新某配置的启用状态（自动推广转发启停用，避免覆盖其它字段）"""
    init_db()
    conn = _conn()
    try:
        conn.execute("UPDATE promote_configs SET enabled=?, updated_at=? WHERE id=?",
                     (1 if enabled else 0, _now(), cfg_id))
        conn.commit()
    finally:
        conn.close()


def reset_interrupted_tasks():
    """启动恢复：把 status=1（执行中）的残留任务重置为 status=0（保留 processed 进度），
    使其可被 process_promote 重新领取并从断点续跑。返回重置的任务数。

    [FIX-20261228-S1] 顺带复位"被看门狗误判卡死"的 status=3（error 里有旧版判定文案），
    否则改版前留下的那条任务重启后永远停在「失败」，不会续跑。其它真异常（MTProto 未就绪、
    扫描失败等）不动，需用户手动重试。
    """
    init_db()
    conn = _conn()
    try:
        # [FIX-20261024-D-01/D-08] 去掉 AND type='forward'，撤回(recall)类任务中断后也能恢复
        cur = conn.execute(
            "UPDATE promote_tasks SET status=0, result='已恢复，等待续跑', updated_at=? "
            "WHERE status=1",
            (_now(),),
        )
        conn.commit()
        n = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
        try:
            cur2 = conn.execute(
                "UPDATE promote_tasks SET status=0, result='已恢复，等待续跑', updated_at=? "
                "WHERE status=3 AND (error LIKE '%判定任务卡死%' OR error LIKE '%判定异常终止%')",
                (_now(),),
            )
            conn.commit()
            n += cur2.rowcount if cur2.rowcount and cur2.rowcount > 0 else 0
        except Exception:
            pass
        return n
    finally:
        conn.close()


# ===================== 跳过重复（文件ID去重） =====================

def is_dup(cfg_id, src_chat_id, doc_id, dst_chat_id=None):
    """判断某文件是否已转发过（文件ID去重）。
    [FIX-20261227-C6] 带 dst_chat_id 时只认"已发到该目标群"的记录；
    dst_chat_id=None 时退回旧语义（不限目标群），仅供未改造的调用点兼容。"""
    if not doc_id:
        return False
    init_db()
    conn = _conn()
    try:
        if dst_chat_id is None:
            r = conn.execute(
                "SELECT 1 FROM promote_dup WHERE cfg_id=? AND src_chat_id=? AND doc_id=? LIMIT 1",
                (cfg_id, src_chat_id, int(doc_id)),
            ).fetchone()
        else:
            r = conn.execute(
                "SELECT 1 FROM promote_dup WHERE cfg_id=? AND src_chat_id=? AND dst_chat_id=? AND doc_id=? LIMIT 1",
                (cfg_id, src_chat_id, int(dst_chat_id or 0), int(doc_id)),
            ).fetchone()
        return r is not None
    finally:
        conn.close()


def mark_dup(cfg_id, src_chat_id, doc_id, dst_chat_id=0):
    """记录某文件已转发到某目标群（幂等，唯一键防重）。"""
    if not doc_id:
        return
    init_db()
    conn = _conn()
    try:
        conn.execute(
            "INSERT OR IGNORE INTO promote_dup (cfg_id, src_chat_id, dst_chat_id, doc_id, created_at) VALUES (?,?,?,?,?)",
            (cfg_id, src_chat_id, int(dst_chat_id or 0), int(doc_id), _now()),
        )
        conn.commit()
    finally:
        conn.close()


def set_last_scan(cfg_id, msg_id):
    """启动补扫推进游标：记录该规则已补扫到的最大来源消息 id。
    重启后从游标之后续扫，避免重复扫历史（配合 skip_dup 双保险）。"""
    init_db()
    conn = _conn()
    try:
        conn.execute("UPDATE promote_configs SET last_scan=?, updated_at=? WHERE id=?",
                     (int(msg_id or 0), _now(), cfg_id))
        conn.commit()
    finally:
        conn.close()


def set_scan_offset(cfg_id, msg_id):
    """[FIX-20261227-C3] 续扫游标（旧端）：记录该规则已扫到的最旧来源 msg_id。
    下次任务用这个 id 作为 iter_messages 的 offset_id 继续往更旧的方向扫，
    不再每次都从最新（limit 窗口顶部）重扫一遍。"""
    init_db()
    conn = _conn()
    try:
        conn.execute("UPDATE promote_configs SET scan_offset_id=?, updated_at=? WHERE id=?",
                     (int(msg_id or 0), _now(), cfg_id))
        conn.commit()
    finally:
        conn.close()


def get_sent_src_ids(src_chat_id, dst_chat_id=None):
    """[FIX-20261227-C5] 该来源会话「历史上已成功转发过」的 src_msg_id 集合（跨任务复用）。
    [FIX-20261227-C6] 必须带 dst_chat_id：原来只按来源会话查，换新目标群时会把
    "已发到老群"误当成"已发到新群"，新群永久收不到这批消息。"""
    init_db()
    conn = _conn()
    try:
        if dst_chat_id is None:
            rows = conn.execute(
                "SELECT DISTINCT src_msg_id FROM promote_sends WHERE src_chat_id=? AND src_msg_id>0",
                (int(src_chat_id),)).fetchall()
        else:
            rows = conn.execute(
                "SELECT DISTINCT src_msg_id FROM promote_sends WHERE src_chat_id=? AND dst_chat_id=? AND src_msg_id>0",
                (int(src_chat_id), int(dst_chat_id))).fetchall()
        return {int(r["src_msg_id"]) for r in rows if r["src_msg_id"]}
    finally:
        conn.close()


# ===================== 目标群已有文件索引（发送前排除目标群已存在） =====================

def _init_dst_tables(conn):
    """目标群索引表（幂等）:promote_dst_index 存目标群扫描到的文件ID；promote_dst_state 记扫描进度。"""
    conn.execute("""CREATE TABLE IF NOT EXISTS promote_dst_index (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        dst_chat_id INTEGER NOT NULL,
        doc_id INTEGER NOT NULL,
        msg_id INTEGER DEFAULT 0,
        created_at TEXT
    )""")
    conn.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_dst_key ON promote_dst_index(dst_chat_id, doc_id)")
    conn.execute("""CREATE TABLE IF NOT EXISTS promote_dst_state (
        dst_chat_id INTEGER PRIMARY KEY,
        top_msg_id INTEGER DEFAULT 0,
        indexed INTEGER DEFAULT 0,
        updated_ts INTEGER DEFAULT 0
    )""")


def _init_scan_snapshot_table(conn):
    """[FIX-20261227-S1] 扫描快照表：把"扫一次得到的清单"落库复用。
    原来续扫游标一旦因 failed/停止而不推进（scan_offset_id 恒为 0），每次任务启动、
    每次重启容器都 offset_id=0 从最新往旧全量重扫 26,213 条（单次 5~6 分钟，页面只有"准备中"）。"""
    conn.execute("""CREATE TABLE IF NOT EXISTS promote_scan_snapshot (
        cfg_id INTEGER PRIMARY KEY,
        src_chat_id INTEGER NOT NULL,
        filters TEXT DEFAULT 'all',
        total INTEGER DEFAULT 0,
        msg_ids TEXT DEFAULT '',
        new_cursor INTEGER DEFAULT 0,
        old_cursor INTEGER DEFAULT 0,
        created_at TEXT,
        updated_at TEXT
    )""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_snap_src ON promote_scan_snapshot(src_chat_id)")


def save_scan_snapshot(cfg_id, src_chat_id, filters, msg_ids, total=0, new_cursor=0, old_cursor=0):
    """落库扫描清单（同一 cfg 只保留一份，最后写的为准）。返回存进去的条数。"""
    if not cfg_id or not src_chat_id:
        return 0
    init_db()
    conn = _conn()
    try:
        _init_scan_snapshot_table(conn)
        mids = ",".join(str(int(x)) for x in (msg_ids or []) if x)
        now = _now()
        conn.execute(
            "INSERT INTO promote_scan_snapshot "
            "(cfg_id, src_chat_id, filters, total, msg_ids, new_cursor, old_cursor, created_at, updated_at) "
            "VALUES (?,?,?,?,?,?,?,?,?) "
            "ON CONFLICT(cfg_id) DO UPDATE SET src_chat_id=excluded.src_chat_id, filters=excluded.filters, "
            "total=excluded.total, msg_ids=excluded.msg_ids, new_cursor=excluded.new_cursor, "
            "old_cursor=excluded.old_cursor, updated_at=excluded.updated_at",
            (int(cfg_id), int(src_chat_id), str(filters or "all"), int(total or 0), mids,
             int(new_cursor or 0), int(old_cursor or 0), now, now),
        )
        conn.commit()
        return len(mids.split(",")) if mids else 0
    finally:
        conn.close()


def get_scan_snapshot(cfg_id, src_chat_id=None, filters=None):
    """读扫描快照。来源群或筛选条件变了则视为作废（返回 None，需要重新扫一次）。"""
    if not cfg_id:
        return None
    init_db()
    conn = _conn()
    try:
        _init_scan_snapshot_table(conn)
        row = conn.execute("SELECT * FROM promote_scan_snapshot WHERE cfg_id=?", (int(cfg_id),)).fetchone()
        if not row:
            return None
        d = dict(row)
        if src_chat_id and int(d.get("src_chat_id") or 0) != int(src_chat_id):
            return None
        if filters and str(d.get("filters") or "all") != str(filters):
            return None
        mids = [int(x) for x in str(d.get("msg_ids") or "").split(",") if x.strip().isdigit()]
        return {
            "cfg_id": d["cfg_id"],
            "src_chat_id": d.get("src_chat_id"),
            "filters": d.get("filters") or "all",
            "total": int(d.get("total") or 0),
            "msg_ids": mids,
            "new_cursor": int(d.get("new_cursor") or 0),
            "old_cursor": int(d.get("old_cursor") or 0),
            "updated_at": d.get("updated_at"),
        }
    finally:
        conn.close()


def clear_scan_snapshot(cfg_id):
    """清掉快照（用户要求"重扫历史"时才用）。"""
    if not cfg_id:
        return
    init_db()
    conn = _conn()
    try:
        _init_scan_snapshot_table(conn)
        conn.execute("DELETE FROM promote_scan_snapshot WHERE cfg_id=?", (int(cfg_id),))
        conn.commit()
    finally:
        conn.close()


def index_dst_files(dst_chat_id, rows):
    """写入"目标群已有文件"索引。rows=[(doc_id, msg_id), ...]
    [FIX-20261113] 冲突时不再简单忽略：旧记录 msg_id=0 而本次有真实 msg_id 时更新为真实值，
    这样后续 reconcile 才知道这条属于哪个消息区间。"""
    if not dst_chat_id or not rows:
        return
    init_db()
    conn = _conn()
    try:
        _init_dst_tables(conn)
        for doc_id, msg_id in rows:
            if not doc_id:
                continue
            mid = int(msg_id or 0)
            conn.execute(
                "INSERT INTO promote_dst_index (dst_chat_id, doc_id, msg_id, created_at) VALUES (?,?,?,?) "
                "ON CONFLICT(dst_chat_id, doc_id) DO UPDATE SET msg_id=excluded.msg_id "
                "WHERE promote_dst_index.msg_id=0 AND excluded.msg_id>0",
                (int(dst_chat_id), int(doc_id), mid, _now()),
            )
        conn.commit()
    finally:
        conn.close()


def reconcile_dst_files(dst_chat_id, lo_msg_id, hi_msg_id, seen_doc_ids):
    """[FIX-20261113] 以本次扫描窗口 [lo, hi] 为准，删掉库内"落在该窗口里、但本次没扫到"的记录。
    窗口外（更早的历史）一律不动：limit 只覆盖最近 N 条，不能据此判断更早的记录已不存在。"""
    if not dst_chat_id or not lo_msg_id or not hi_msg_id or hi_msg_id < lo_msg_id:
        return 0
    seen = [int(d) for d in (seen_doc_ids or []) if d]
    init_db()
    conn = _conn()
    try:
        _init_dst_tables(conn)
        if seen:
            ph = ",".join("?" for _ in seen)
            cur = conn.execute(
                "DELETE FROM promote_dst_index WHERE dst_chat_id=? AND msg_id BETWEEN ? AND ? "
                "AND doc_id NOT IN (" + ph + ")",
                tuple([int(dst_chat_id), int(lo_msg_id), int(hi_msg_id)] + seen),
            )
        else:
            cur = conn.execute(
                "DELETE FROM promote_dst_index WHERE dst_chat_id=? AND msg_id BETWEEN ? AND ?",
                (int(dst_chat_id), int(lo_msg_id), int(hi_msg_id)),
            )
        conn.commit()
        return int(cur.rowcount or 0)
    finally:
        conn.close()


def is_in_dst(dst_chat_id, doc_id):
    """目标群是否已有该文件（按文件ID）"""
    if not dst_chat_id or not doc_id:
        return False
    init_db()
    conn = _conn()
    try:
        _init_dst_tables(conn)
        r = conn.execute(
            "SELECT 1 FROM promote_dst_index WHERE dst_chat_id=? AND doc_id=? LIMIT 1",
            (int(dst_chat_id), int(doc_id)),
        ).fetchone()
        return r is not None
    finally:
        conn.close()


def dst_msg_id_of(dst_chat_id, doc_id):
    """[FIX-20261115-SF] 目标群索引里该文件对应的 msg_id（用于详情页给"目标群已有"那条做链接），0=没有"""
    if not dst_chat_id or not doc_id:
        return 0
    init_db()
    conn = _conn()
    try:
        _init_dst_tables(conn)
        r = conn.execute(
            "SELECT msg_id FROM promote_dst_index WHERE dst_chat_id=? AND doc_id=? LIMIT 1",
            (int(dst_chat_id), int(doc_id)),
        ).fetchone()
        return int(r["msg_id"] or 0) if r else 0
    finally:
        conn.close()


def count_dst_files(dst_chat_id):
    """目标群索引里的文件条数"""
    if not dst_chat_id:
        return 0
    init_db()
    conn = _conn()
    try:
        _init_dst_tables(conn)
        r = conn.execute("SELECT COUNT(1) AS n FROM promote_dst_index WHERE dst_chat_id=?",
                         (int(dst_chat_id),)).fetchone()
        return int(r["n"] or 0) if r else 0
    finally:
        conn.close()


def get_dst_state(dst_chat_id):
    """目标群索引状态 {top_msg_id, indexed, updated_ts}"""
    init_db()
    conn = _conn()
    try:
        _init_dst_tables(conn)
        r = conn.execute("SELECT * FROM promote_dst_state WHERE dst_chat_id=?",
                         (int(dst_chat_id),)).fetchone()
        return dict(r) if r else {"dst_chat_id": int(dst_chat_id), "top_msg_id": 0, "indexed": 0, "updated_ts": 0}
    finally:
        conn.close()


def set_dst_state(dst_chat_id, top_msg_id, indexed=None):
    """更新目标群索引进度（不传 indexed 则保留原值）"""
    init_db()
    conn = _conn()
    try:
        _init_dst_tables(conn)
        cur = conn.execute("SELECT indexed FROM promote_dst_state WHERE dst_chat_id=?",
                           (int(dst_chat_id),)).fetchone()
        old = int(cur["indexed"]) if cur else 0
        n = old if indexed is None else int(indexed)
        conn.execute(
            "INSERT INTO promote_dst_state (dst_chat_id, top_msg_id, indexed, updated_ts) VALUES (?,?,?,?) "
            "ON CONFLICT(dst_chat_id) DO UPDATE SET top_msg_id=excluded.top_msg_id, indexed=excluded.indexed, updated_ts=excluded.updated_ts",
            (int(dst_chat_id), int(top_msg_id or 0), n, int(time.time())),
        )
        conn.commit()
    finally:
        conn.close()


def clear_dst_index(dst_chat_id=None):
    """清空目标群索引（全量或指定群）"""
    init_db()
    conn = _conn()
    try:
        _init_dst_tables(conn)
        if dst_chat_id:
            conn.execute("DELETE FROM promote_dst_index WHERE dst_chat_id=?", (int(dst_chat_id),))
            conn.execute("DELETE FROM promote_dst_state WHERE dst_chat_id=?", (int(dst_chat_id),))
        else:
            conn.execute("DELETE FROM promote_dst_index")
            conn.execute("DELETE FROM promote_dst_state")
        conn.commit()
    finally:
        conn.close()
