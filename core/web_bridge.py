# openbot\core\web_bridge.py
"""
【core Web 下载请求桥】消费 data/look.db 中 web_requests 表的下载请求（[2026-12-07] 修正旧注释：原写 download/，实际路径取自 core.database.LOOK_DB_PATH，在 data/）。

谁写请求：gfiles（网页批量下载/链接下载/重试）等 web 端插件——web 进程没有 MTProto，
         不能直接调下载引擎，只能写请求表。
谁消费：本模块（core 系统层，跑在 bot 进程内，有 MTProto）——写入即触发（非轮询），
        建任务后走 core.download_engine 统一下载引擎。

边界：
  - 本模块不 import 任何 features 插件（插件独立原则：直接连 look.db 文件）。
  - watch（批量下载附带自动监听）与 retry（重试重启任务）的插件特有行为，通过回调挂点
    由下载插件（features/downloader/mt_downloader）注册；未注册时自动降级：
      watch → 只下载已选文件，不持续监听；
      retry → 只重下已登记文件，不重新扫描。
  - mt_downloader 删除/重写不影响本模块：网页下载链路始终可用。
"""
import asyncio
from core import client_ops
import json
import logging
import os
import sqlite3
import time
import uuid

from core.client_ops import get_entity, get_messages
from core.database import (
    JOB_DOWNLOADING, JOB_LISTENING, JOB_PENDING, TASK_FAILED,
    TASK_PENDING, TASK_SKIPPED, _db_conn, _now, add_task, create_job, delete_job,
    get_job, is_media_downloaded, update_job_status,
)
from core import download_engine as _engine
from core.download_engine import _download_pending_tasks
from core.download_runner import start_run_job, normalize_target

logger = logging.getLogger(__name__)

REQ_PENDING = 0
REQ_RUNNING = 1
REQ_DONE = 2
REQ_FAILED = 3

# look 插件数据库（web_requests 下载请求队列）：统一用 core.database 的路径
from core.database import LOOK_DB_PATH as _LOOK_DB_PATH

# 并发统计：一次并行统计多个群，避免"更新群文件统计"串行太慢
# [FIX-20261201-P1-1] 12 并发 × 每群 3 次 get_messages，一次刷 461 个群会在 9 分钟内打
# 1400+ 次 MTProto 请求，触发 Telegram 限流后整条请求消费链 60s 超时、20 分钟不自愈。
# 降到 4 并发，并在每群之间留间隔（见 _bg_stats），宁可慢也不要打爆。
STAT_CONCURRENT = int(os.getenv("STAT_CONCURRENT", "4"))        # 每次并行统计的群数
STAT_GROUP_GAP = float(os.getenv("STAT_GROUP_GAP", "0.4"))      # 相邻两次统计之间的间隔（秒）

# [FIX-20261213-WEB4] 心跳与所有权：
#   原来的回收口径是「updated_at 超 30 分钟 → 重置回 PENDING」，只认"最后一次写状态的时间"，
#   长任务（大文件下载、整群统计）跑过 30 分钟就会被另一条 drain 链路领走重跑一遍。
#   现在：领取时写 owner_token（本次 consumer 的 UUID），运行期由后台协程每 REQ_HEARTBEAT_SECONDS
#   刷新 heartbeat_at；回收只看 heartbeat_at，且必须是原子条件更新 + 清空 owner，
#   旧 owner 回来后 _still_owner() 为 False，不会再往下建任务。
REQ_HEARTBEAT_SECONDS = int(os.getenv("REQ_HEARTBEAT_SECONDS", "20"))   # 心跳刷新间隔
REQ_STALE_SECONDS = int(os.getenv("REQ_STALE_SECONDS", "240"))         # 心跳超过 4 个周期算失联
_OWNERS: dict = {}                  # req_id -> owner_token（本进程当前持有的请求）
_HB_TASK = None                     # 后台心跳协程（进程内只起一次）

# ---- 插件回调挂点（由 features/downloader/mt_downloader 注册；未注册自动降级）----
# 注：watch 监听已下沉 core/watch_monitor（core 内部直连，不再需要插件注册回调）
_restart_job_cb = None     # async (manager, jid, job_type) -> None：完整重启任务（重扫+下载）
# [FIX-20261024-A-12] 模块级标志：进程内只补一次 schema（原每次开连接跑 7 条 ALTER TABLE）
# [FIX-20261214-WEB5] 但"只补一次"会让运行中换库（还原备份/拷入新 look.db）缺列且永不重补。
#   改为：记录补列时间 + 库文件签名（inode/dev），文件被替换或超过 TTL 就自动重检一次。
_SCHEMA_RECHECK_SECONDS = int(os.getenv("SCHEMA_RECHECK_SECONDS", "600"))
_schema_checked_at = 0.0     # 上次成功补列的时间（time.time()）
_schema_db_sig = None        # 上次补列时的库文件签名 (st_ino, st_dev)


def set_restart_job_callback(fn):
    """注册"重试任务重启"处理器（下载插件提供，含重新扫描）"""
    global _restart_job_cb
    _restart_job_cb = fn


def _look_db_conn():
    """连接 look 插件数据库（WAL + 30s timeout）；文件不存在时返回 None"""
    global _schema_checked_at, _schema_db_sig
    if not os.path.exists(_LOOK_DB_PATH):
        return None
    conn = sqlite3.connect(_LOOK_DB_PATH, timeout=30)
    # [FIX-20261214-WEB5] 是否需要补列：没补过 / 超 TTL / 库文件被换掉（inode 变化）
    need_schema = _schema_checked_at <= 0
    sig = None
    if not need_schema:
        try:
            st = os.stat(_LOOK_DB_PATH)
            sig = (st.st_ino, st.st_dev)
            if _schema_db_sig is not None and sig != _schema_db_sig:
                logger.info("🔄 look.db 已被替换（inode 变化），重新补齐 web_requests 字段")
                need_schema = True
            elif (time.time() - _schema_checked_at) > _SCHEMA_RECHECK_SECONDS:
                need_schema = True   # 周期自检：兜住在原文件上被覆盖/还原的情况
        except Exception:
            need_schema = True
    if need_schema:
        # schema 不需要每次开连接都跑：正常只补一次，换库或落 TTL 时重补
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            # 自动补所有缺失的表字段，兼容旧版本数据库
            for col, ddl in [
                ("payload", "TEXT DEFAULT '{}'"),
                ("watch", "INTEGER DEFAULT 0"),
                ("chat_name", "TEXT DEFAULT ''"),
                ("msg_id", "INTEGER DEFAULT 0"),
                ("file_name", "TEXT DEFAULT ''"),
                ("document_id", "TEXT DEFAULT ''"),
                ("file_size", "INTEGER DEFAULT 0"),
                ("result", "TEXT DEFAULT ''"),
                ("heartbeat_at", "TEXT DEFAULT ''"),
                ("owner_token", "TEXT DEFAULT ''"),
            ]:
                try:
                    conn.execute(f"ALTER TABLE web_requests ADD COLUMN {col} {ddl}")
                except Exception:
                    pass
            conn.commit()
            if sig is None:
                try:
                    st = os.stat(_LOOK_DB_PATH)
                    sig = (st.st_ino, st.st_dev)
                except Exception:
                    sig = None
            _schema_checked_at = time.time()
            _schema_db_sig = sig
        except Exception:
            pass
    return conn


def _web_requests_table_exists():
    """web_requests 表在 look.db 里（look 插件所有），本模块只读不建（尊重插件独立性）"""
    conn = _look_db_conn()
    if conn is None:
        return False
    try:
        row = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='web_requests'"
        ).fetchone()
        return row is not None
    finally:
        conn.close()


# [FIX-20261212-R1] 原子领取：原实现是"先 SELECT status=0 一条 → 再单独 UPDATE 置 1"，
#   两条 drain 链路（drain 钩子 / 手动触发 / 定时任务）同时进来时都能查到同一条，
#   于是同一个请求被执行两次（重复建任务、重复下载）。
#   现在把"选 + 置为 RUNNING"收进一个 BEGIN IMMEDIATE 事务，UPDATE 必须带 status=0 条件，
#   只有 rowcount==1 才算抢到；抢不到就当没这条，下次再领。
def _claim_request(req_type, extra_columns=""):
    """原子领取一条 status=PENDING 的 web_requests。

    返回 (id, <extra_columns...>) 元组；没抢到返回 None。
    """
    conn = _look_db_conn()
    if conn is None:
        return None
    try:
        conn.execute("BEGIN IMMEDIATE")
        picked = conn.execute(
            "SELECT id FROM web_requests WHERE type=? AND status=? ORDER BY id ASC LIMIT 1",
            (req_type, REQ_PENDING),
        ).fetchone()
        if not picked:
            conn.commit()
            return None
        req_id = picked[0]
        _owner = uuid.uuid4().hex[:16]
        cur = conn.execute(
            "UPDATE web_requests SET status=?, updated_at=?, heartbeat_at=?, owner_token=? "
            "WHERE id=? AND status=?",
            (REQ_RUNNING, _now(), _now(), _owner, req_id, REQ_PENDING),
        )
        if cur.rowcount != 1:
            conn.rollback()
            return None
        cols = "chat_id, chat_name, msg_id, payload"
        if extra_columns:
            cols = cols + ", " + extra_columns
        row = conn.execute(
            f"SELECT id, {cols} FROM web_requests WHERE id=?", (req_id,)
        ).fetchone()
        conn.commit()
        _OWNERS[req_id] = _owner
        _ensure_heartbeat_task()
        return row
    except Exception as e:
        try:
            conn.rollback()
        except Exception:
            pass
        logger.error(f"❌ 领取 web_requests({req_type}) 失败: {e}")
        return None
    finally:
        conn.close()


# ===== [FIX-20261213-WEB4] 心跳 / 所有权 / 原子回收 =====

def _still_owner(req_id):
    """本进程是否仍持有这条请求（被回收或换人后会变 False）。"""
    owner = _OWNERS.get(req_id)
    if not owner:
        return False
    conn = _look_db_conn()
    if conn is None:
        return False
    try:
        row = conn.execute(
            "SELECT 1 FROM web_requests WHERE id=? AND status=? AND owner_token=?",
            (req_id, REQ_RUNNING, owner),
        ).fetchone()
        return row is not None
    except Exception:
        return False
    finally:
        conn.close()


def _release_owner(req_id):
    _OWNERS.pop(req_id, None)


def _hb_update_once():
    """把本进程持有的 RUNNING 请求心跳刷一遍；不再 RUNNING 的自动摘掉。"""
    if not _OWNERS:
        return
    conn = _look_db_conn()
    if conn is None:
        return
    try:
        for req_id, owner in list(_OWNERS.items()):
            cur = conn.execute(
                "UPDATE web_requests SET heartbeat_at=? WHERE id=? AND status=? AND owner_token=?",
                (_now(), req_id, REQ_RUNNING, owner),
            )
            if cur.rowcount != 1:
                _OWNERS.pop(req_id, None)
        conn.commit()
    except Exception as e:
        logger.debug(f"心跳刷新失败: {e}")
    finally:
        conn.close()


def _ensure_heartbeat_task():
    """进程内起一个后台心跳协程（只起一次）。"""
    global _HB_TASK
    if _HB_TASK is not None and not _HB_TASK.done():
        return
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return

    async def _loop():
        while True:
            try:
                await asyncio.to_thread(_hb_update_once)
            except Exception:
                pass
            await asyncio.sleep(max(5, REQ_HEARTBEAT_SECONDS))

    _HB_TASK = loop.create_task(_loop())
    logger.info(f"💓 web_requests 心跳协程已启动（每 {REQ_HEARTBEAT_SECONDS}s，失联阈值 {REQ_STALE_SECONDS}s）")


def reclaim_stale_requests():
    """把心跳失联的 RUNNING 请求重置回 PENDING（原子条件更新 + 清空 owner）。

    同时兼容老库：没有 heartbeat_at 的历史行回落到 updated_at。
    """
    from datetime import datetime, timedelta
    cutoff = (datetime.now() - timedelta(seconds=REQ_STALE_SECONDS)).strftime("%Y-%m-%d %H:%M:%S")
    conn = _look_db_conn()
    if conn is None:
        return 0
    try:
        cur = conn.execute(
            "UPDATE web_requests SET status=?, updated_at=?, owner_token='' "
            "WHERE status=? AND COALESCE(NULLIF(heartbeat_at,''), updated_at) < ?",
            (REQ_PENDING, _now(), REQ_RUNNING, cutoff),
        )
        conn.commit()
        n = cur.rowcount or 0
        if n:
            logger.warning(f"♻️ 回收心跳失联请求 {n} 条（阈值 {REQ_STALE_SECONDS}s）")
        return n
    except Exception as e:
        logger.error(f"❌ 回收失联 web_requests 失败: {e}")
        return 0
    finally:
        conn.close()


async def consume_download_requests(manager):
    """消费 web_requests 表 type='retry' / 'download_batch' / 'download_link' / 'download' 的待处理请求：
    - retry：重置失败/已删除文件后重启任务（web 下载任务页的"重试"按钮）
    - download_batch：批量下载（1 个任务登记全部文件；watch=true 时附带自动监听）
    - download_link：t.me 链接下载（解析实体 → 取消息/相册 → 下载）
    - download：单条下载
    """
    if not _web_requests_table_exists():
        return

    # ---- 状态回收：只回收"心跳失联"的请求 ----
    # [FIX-20261213-WEB4] 原来按 updated_at 超 30 分钟回收：长任务（大文件、整群统计）
    #   跑过 30 分钟会被另一条 drain 领走重跑一遍。现在改成心跳口径（见 reclaim_stale_requests）：
    #   进程活着就每 20s 刷 heartbeat_at，只有真死的 consumer 才会被回收，且回收时清空 owner。
    try:
        reclaim_stale_requests()
    except Exception:
        pass

    # ---- 重试请求（type='retry'，chat_id 存 jid）：与 /dl_continue 同链路 ----
    try:
        rrow = _claim_request("retry")
        if rrow:
            # [FIX-20261213-WEB4] 领取后立刻校验所有权：若在 import/扫描期间已被回收换手，
            #   本进程不能再往下执行（否则与新的 owner 重复重启任务）。
            if not _still_owner(rrow[0]):
                logger.warning(f"⚠️ retry 请求 #{rrow[0]} 已被回收换手，跳过")
                return
            rreq_id, rjid, _rchat_name, _rmsg_id, _rpayload = rrow
            try:
                rjob = get_job(rjid)
                if not rjob:
                    raise Exception(f"任务 #{rjid} 不存在")
                # 重置失败/已删除文件为待下载
                conn2 = _db_conn()
                try:
                    conn2.execute(
                        "UPDATE tasks SET status=?, updated_at=? WHERE jid=? AND status IN (?, ?)",
                        (TASK_PENDING, _now(), rjid, TASK_FAILED, TASK_SKIPPED),
                    )
                    conn2.commit()
                finally:
                    conn2.close()
                # 置待扫描并重启任务（从断点继续）
                update_job_status(rjid, JOB_PENDING)
                if _restart_job_cb is not None:
                    # 下载插件在 → 走原 run_job（重扫 + 下载，行为与历史一致）
                    await _restart_job_cb(manager, rjid, rjob["type"])
                else:
                    # 下载插件未加载 → 降级：只重下已登记文件（不重新扫描）
                    await _download_pending_tasks(manager, rjid)
                conn = _look_db_conn()
                if conn:
                    try:
                        conn.execute(
                            "UPDATE web_requests SET status=?, result=?, updated_at=? WHERE id=?",
                            (REQ_DONE, f"已重启任务 #{rjid}", _now(), rreq_id),
                        )
                        conn.commit()
                    finally:
                        conn.close()
                logger.info(f"🌐 Web 重试请求 #{rreq_id} 已执行 → 任务 #{rjid}")
            except Exception as e:
                logger.error(f"❌ Web 重试请求处理失败 req_id={rreq_id}: {e}")
                conn = _look_db_conn()
                if conn:
                    try:
                        conn.execute(
                            "UPDATE web_requests SET status=?, result=?, updated_at=? WHERE id=?",
                            (REQ_FAILED, f"重试失败: {e}", _now(), rreq_id),
                        )
                        conn.commit()
                    finally:
                        conn.close()
            return  # 每次消费一个请求（download 与 retry 分开处理，互不阻塞）
    except Exception as e:
        logger.error(f"❌ Web 重试请求消费异常: {e}")
        return

    # ---- 群监听开关请求（type='watch_toggle'，payload={"on":1/0}）：群列表监听开关 ----
    try:
        wrow = _claim_request("watch_toggle")
        if wrow:
            if not _still_owner(wrow[0]):
                logger.warning(f"⚠️ watch_toggle 请求 #{wrow[0]} 已被回收换手，跳过")
                return
            wreq_id, wchat_id, _wchat_name, _wmsg_id, wpayload = wrow
            try:
                from core import watch_monitor as _wm
                wdata = json.loads(wpayload or "{}")
                # 只更新转发/下载配置，不自动开关监听
                fwd = int(wdata.get("forward_saved", -1))
                dl = int(wdata.get("download_local", -1))
                # 自动补dialogs表缺失字段
                try:
                    lconn = _look_db_conn()
                    if lconn:
                        try:
                            lconn.execute("ALTER TABLE dialogs ADD COLUMN forward_saved INTEGER DEFAULT 0")
                        except Exception:
                            pass
                        try:
                            lconn.execute("ALTER TABLE dialogs ADD COLUMN download_local INTEGER DEFAULT 0")
                        except Exception:
                            pass
                        lconn.commit()
                        lconn.close()
                except Exception:
                    pass
                # 只更新有值的配置项
                if fwd >=0 or dl >=0:
                    try:
                        lconn = _look_db_conn()
                        if lconn:
                            sets = []
                            params = []
                            if fwd >=0:
                                sets.append("forward_saved=?")
                                params.append(fwd)
                            if dl >=0:
                                sets.append("download_local=?")
                                params.append(dl)
                            params.append(str(wchat_id))
                            lconn.execute(
                                f"UPDATE dialogs SET {','.join(sets)} WHERE chat_id=?",
                                params
                            )
                            lconn.commit()
                            lconn.close()
                    except Exception:
                        pass
                    # 配置更新完成，标记请求完成，直接结束本请求
                    conn = _look_db_conn()
                    if conn:
                        conn.execute(
                            "UPDATE web_requests SET status=?, result=?, updated_at=? WHERE id=?",
                            (REQ_DONE, "配置已保存", _now(), wreq_id),
                        )
                        conn.commit()
                        conn.close()
                    logger.info(f"💾 监听配置已保存 chat={wchat_id} fwd={fwd} dl={dl}")
                    return
                # 处理监听开关on/off
                want_on = bool(wdata.get("on"))
                cur_job = None
                try:
                    cconn = _db_conn()
                    try:
                        for wj in cconn.execute(
                            "SELECT jid FROM jobs WHERE type='watch' AND source=?", (str(wchat_id),)
                        ).fetchall():
                            jj = get_job(wj[0])
                            if jj and jj["status"] == JOB_LISTENING:
                                cur_job = jj
                                break
                    finally:
                        cconn.close()
                except Exception:
                    pass
                if want_on:
                    if cur_job:
                        await _wm.register_watch_by_job(manager, cur_job["jid"])
                        result = f"已开启监听 (任务 #{cur_job['jid']})"
                    else:
                        jid = create_job("watch", str(wchat_id), "all", _engine.SAVED_USER_ID)
                        await _wm.register_watch_by_job(manager, jid)
                        update_job_status(jid, JOB_LISTENING)
                        result = f"已开启该群自动监听 (任务 #{jid})"
                else:
                    if cur_job:
                        _wm.unregister_watch_by_job(cur_job["jid"])
                        delete_job(cur_job["jid"])
                        result = f"已停止并删除监听任务 #{cur_job['jid']}"
                    else:
                        result = "该群当前未在监听"
                conn = _look_db_conn()
                if conn:
                    try:
                        conn.execute(
                            "UPDATE web_requests SET status=?, result=?, updated_at=? WHERE id=?",
                            (REQ_DONE, result, _now(), wreq_id),
                        )
                        conn.commit()
                    finally:
                        conn.close()
                logger.info(f"📡 Web 群监听开关 req={wreq_id} chat={wchat_id} on={want_on} → {result}")
            except Exception as e:
                logger.error(f"❌ Web 群监听开关处理失败 req_id={wreq_id}: {e}")
                conn = _look_db_conn()
                if conn:
                    try:
                        conn.execute(
                            "UPDATE web_requests SET status=?, result=?, updated_at=? WHERE id=?",
                            (REQ_FAILED, f"监听开关失败: {e}", _now(), wreq_id),
                        )
                        conn.commit()
                    finally:
                        conn.close()
            return  # 每次消费一个请求
    except Exception as e:
        logger.error(f"❌ Web 群监听开关消费异常: {e}")
        return

    # ---- 批量下载请求（type='download_batch'，payload 为文件数组 JSON）：1 个任务登记全部文件 ----
    try:
        brow = _claim_request("download_batch", "watch")
        if brow:
            if not _still_owner(brow[0]):
                logger.warning(f"⚠️ download_batch 请求 #{brow[0]} 已被回收换手，跳过")
                return
            breq_id, bchat_id, bchat_name, _bmsg_id, bpayload, bwatch = brow
            try:
                files = json.loads(bpayload or "[]")
                if not files:
                    raise Exception("批量请求无文件")
                # 一次创建 1 个任务，全部文件登记进该任务 → 一个任务一个详情
                if bwatch:
                    # 纯监听：创建 watch 任务并注册监听，不下载选中文件
                    # （勾选监听 = 只自动下载该群以后的新文件；历史文件由扫描/手动下载负责）
                    # [FIX-20261213-WEB3] 生命周期收紧：job 建出来先停在待扫描(0)，
                    #   注册监听成功才置 LISTENING；注册失败一律置 CANCELLED（原来会留一个
                    #   永远"待扫描"的孤儿 job，列表里看得见、没人听也没人下）。
                    jid = create_job("watch", str(bchat_id), "all", _engine.SAVED_USER_ID)
                    from core import watch_monitor as _wm
                    try:
                        await _wm.register_watch_by_job(manager, jid)
                        update_job_status(jid, JOB_LISTENING)
                        conn = _look_db_conn()
                        if conn:
                            try:
                                conn.execute(
                                    "UPDATE web_requests SET status=?, result=?, updated_at=? WHERE id=?",
                                    (REQ_DONE, f"已开启该群自动监听 (任务 #{jid})", _now(), breq_id),
                                )
                                conn.commit()
                            finally:
                                conn.close()
                        logger.info(f"📡 Web 开启群监听: chat_id={bchat_id} -> jid={jid}")
                    except Exception as e:
                        logger.warning(f"⚠️ Web 开启群监听失败，任务 #{jid} 置为已取消: {e}")
                        try:
                            from core.database import JOB_CANCELLED
                            update_job_status(jid, JOB_CANCELLED)
                        except Exception:
                            pass
                        conn = _look_db_conn()
                        if conn:
                            try:
                                conn.execute(
                                    "UPDATE web_requests SET status=?, result=?, updated_at=? WHERE id=?",
                                    (REQ_FAILED, f"开启监听失败: {e}", _now(), breq_id),
                                )
                                conn.commit()
                            finally:
                                conn.close()
                    return
                jid = create_job("web", str(bchat_id), bchat_name or f"群{bchat_id}", _engine.SAVED_USER_ID)
                # 🚨 共用全局去重（core.database.is_media_downloaded）：已下载/下载中/待下载的媒体跳过
                kept, skipped = [], 0
                for f in files:
                    doc_id = f.get("document_id") or None
                    if doc_id and is_media_downloaded(str(doc_id)):
                        skipped += 1
                        logger.info(f"⏭️ Web 批量下载去重跳过: {f.get('file_name') or f.get('msg_id')} (doc_id={str(doc_id)[:12]}...)")
                        continue
                    kept.append(f)
                if not kept:
                    # 全部重复：正常提示，不当作失败
                    conn = _look_db_conn()
                    if conn:
                        try:
                            conn.execute(
                                "UPDATE web_requests SET status=?, result=?, updated_at=? WHERE id=?",
                                (REQ_DONE, f"全部 {len(files)} 个文件均已下载过，已跳过", _now(), breq_id),
                            )
                            conn.commit()
                        finally:
                            conn.close()
                    logger.info(f"⏭️ Web 批量下载全部重复，已跳过 req_id={breq_id}")
                    return
                for f in kept:
                    add_task(
                        jid, int(f.get("msg_id") or 0), bchat_id, bchat_name or f"群{bchat_id}",
                        f.get("file_name") or str(f.get("msg_id") or 0),
                        int(f.get("file_size") or 0),
                        f.get("document_id") or None,
                        str(bchat_id),
                    )
                # web/watch 任务文件已登记，直接下载（不扫描）
                update_job_status(jid, JOB_DOWNLOADING)
                start_run_job(manager, jid)
                conn = _look_db_conn()
                if conn:
                    try:
                        conn.execute(
                            "UPDATE web_requests SET status=?, result=?, updated_at=? WHERE id=?",
                            (REQ_DONE, f"已加入下载队列 (任务 #{jid}, {len(kept)} 个文件, 跳过 {skipped} 个重复)", _now(), breq_id),
                        )
                        conn.commit()
                    finally:
                        conn.close()
                logger.info(f"🌐 Web 批量下载请求 #{breq_id} 已入队 → 任务 #{jid}（{len(files)} 个文件）")
            except Exception as e:
                logger.error(f"❌ Web 批量下载请求处理失败 req_id={breq_id}: {e}")
                conn = _look_db_conn()
                if conn:
                    try:
                        conn.execute(
                            "UPDATE web_requests SET status=?, result=?, updated_at=? WHERE id=?",
                            (REQ_FAILED, f"批量下载失败: {e}", _now(), breq_id),
                        )
                        conn.commit()
                    finally:
                        conn.close()
            return
    except Exception as e:
        logger.error(f"❌ Web 批量下载请求消费异常: {e}")
        return

    # ---- 链接下载请求（type='download_link'，payload 为 JSON）：解析 t.me 链接 → 取消息/相册 → 下载 ----
    try:
        lrow = _claim_request("download_link")
        if lrow:
            if not _still_owner(lrow[0]):
                logger.warning(f"⚠️ download_link 请求 #{lrow[0]} 已被回收换手，跳过")
                return
            lreq_id, _lchat_id, lchat_name, lmsg_id, lpayload = lrow
            try:
                info = json.loads(lpayload or "{}")
                target = info.get("target") or ""
                msg_id = int(info.get("msg_id") or lmsg_id or 0)
                aggregate = bool(info.get("aggregate"))
                skip_dup = bool(info.get("skip_dup"))
                flt = (info.get("filter") or "all").strip().lower()
                if flt not in ("all", "video", "photo", "document"):
                    flt = "all"
                if not target or not msg_id:
                    raise Exception("链接解析失败：缺少 target 或 msg_id")

                # [FIX-20261212-R7] t.me/c/xxx 抓到的是裸 ID，消费端必须补 -100，
                #   否则 get_entity 把 1234567890 当用户/名字解析 → 链接下载永远失败。
                target = normalize_target(target, info.get("url") or info.get("link") or "")

                # 取 Telethon client
                client = manager.mtproto_client.client if getattr(manager, "mtproto_client", None) else None
                if not client:
                    raise Exception("MTProto 未就绪，请先 /mtlogin")

                # 1. 解析实体
                #   [FIX-20261212-R7] 原来只认 isdigit()，"-1001234567890" 带负号会被当字符串传，
                #   get_entity 按用户名解析失败。改成"去掉负号后是纯数字就当整数"。
                entity = await get_entity(
                    client,
                    int(target) if str(target).lstrip("-").isdigit() else target,
                )
                # 2. 取目标消息
                msg = await get_messages(client, entity, ids=msg_id)
                if not msg:
                    raise Exception("消息不存在（可能已删除或无权限）")
                if not getattr(msg, "media", None):
                    raise Exception("该消息没有可下载的媒体")

                # 3. 相册整组（aggregate=true 且有 grouped_id）
                group_msgs = [msg]
                group_id = getattr(msg, "grouped_id", None)
                if aggregate and group_id:
                    for radius in (50, 300):
                        try:
                            near = await get_messages(
                                client,
                                entity,
                                min_id=max(1, msg_id - radius),
                                max_id=msg_id + radius,
                            )
                            matched = [m for m in near if getattr(m, "grouped_id", None) == group_id]
                            if matched:
                                group_msgs = sorted(matched, key=lambda m: m.id)
                                break
                        except Exception:
                            pass

                # 4. 提取每个消息的文件信息（按 filter 只保留指定类型）
                files_to_dl = []
                for gm in group_msgs:
                    doc = getattr(gm, "document", None)
                    photo = getattr(gm, "photo", None)
                    if not doc and not photo:
                        continue
                    # filter 过滤：video→只要视频文档；photo→只要照片；document→只要文档（视频归文档）；all→全部
                    if flt == "video":
                        if not doc:
                            continue
                        _mt = (getattr(doc, "mime_type", "") or "").lower()
                        _is_vid = _mt.startswith("video/")
                        if not _is_vid:
                            for _attr in (getattr(doc, "attributes", None) or []):
                                if type(_attr).__name__ == "DocumentAttributeVideo":
                                    _is_vid = True
                                    break
                        if not _is_vid:
                            continue
                    elif flt == "photo":
                        if not photo:
                            continue
                    elif flt == "document":
                        if not doc:
                            continue
                    file_name = ""
                    doc_id = None
                    file_size = 0
                    if doc:
                        doc_id = str(getattr(doc, "id", "") or "")
                        file_size = int(getattr(doc, "size", 0) or 0)
                        for attr in (getattr(doc, "attributes", None) or []):
                            fn = getattr(attr, "file_name", None)
                            if fn:
                                file_name = fn
                                break
                    elif photo:
                        # 照片用最大尺寸估算
                        try:
                            file_size = max((getattr(s, "size", 0) or 0) for s in (photo.sizes or []))
                        except Exception:
                            file_size = 0
                        file_name = f"photo_{gm.id}.jpg"
                        # [FIX-20261212-R7] 照片去重键取错层级：
                        #   Telethon 的 Message.photo 本身就是 Photo 对象（不是 MessageMediaPhoto），
                        #   再 getattr(photo, "photo") 恒为 None → document_id 永远空 → 照片从不参与全局去重
                        #   （同一张图换群/换来源会重复下载）。这里直接取 photo.id，保留旧层级兜底。
                        _pid = getattr(photo, "id", None) or getattr(getattr(photo, "photo", None), "id", None)
                        if _pid:
                            doc_id = str(_pid)
                    if not file_name:
                        file_name = f"media_{gm.id}"
                    files_to_dl.append({
                        "msg_id": gm.id,
                        "file_name": file_name,
                        "document_id": doc_id,
                        "file_size": file_size,
                    })

                if not files_to_dl:
                    raise Exception("没有可下载的媒体文件")

                # 5. 重复跳过（skip_dup=true：共用全局去重核心 is_media_downloaded）
                if skip_dup:
                    kept = []
                    for f in files_to_dl:
                        if not f["document_id"]:
                            kept.append(f)
                            continue
                        if is_media_downloaded(str(f["document_id"])):
                            logger.info(f"⏭️ 链接下载跳过重复文件: {f['file_name']} (doc_id={str(f['document_id'])[:12]}...)")
                            continue
                        kept.append(f)
                    files_to_dl = kept
                    if not files_to_dl:
                        raise Exception("全部文件均为重复，已跳过")

                # 6. 创建任务 + 登记文件 + 直接下载（web 类型：文件已登记，不扫描）
                chat_id = int(getattr(entity, "id", 0) or 0)
                chat_name = getattr(entity, "title", None) or getattr(entity, "username", None) or str(chat_id)
                jid = create_job("web", str(chat_id), chat_name, _engine.SAVED_USER_ID)
                for f in files_to_dl:
                    add_task(
                        jid, f["msg_id"], chat_id, chat_name,
                        f["file_name"], f["file_size"],
                        f["document_id"], str(chat_id),
                    )
                update_job_status(jid, JOB_DOWNLOADING)
                start_run_job(manager, jid)

                conn = _look_db_conn()
                if conn:
                    try:
                        conn.execute(
                            "UPDATE web_requests SET status=?, result=?, updated_at=? WHERE id=?",
                            (REQ_DONE, f"已加入下载队列 (任务 #{jid}, {len(files_to_dl)} 个文件)", _now(), lreq_id),
                        )
                        conn.commit()
                    finally:
                        conn.close()
                logger.info(f"🌐 链接下载请求 #{lreq_id} 已入队 → 任务 #{jid}（{len(files_to_dl)} 个文件, aggregate={aggregate}）")
            except Exception as e:
                logger.error(f"❌ 链接下载请求处理失败 req_id={lreq_id}: {e}")
                conn = _look_db_conn()
                if conn:
                    try:
                        conn.execute(
                            "UPDATE web_requests SET status=?, result=?, updated_at=? WHERE id=?",
                            (REQ_FAILED, f"链接下载失败: {e}", _now(), lreq_id),
                        )
                        conn.commit()
                    finally:
                        conn.close()
            return
    except Exception as e:
        logger.error(f"❌ Web 链接下载请求消费异常: {e}")
        return

    # ---- 单条下载请求（type='download'）----
    try:
        row = _claim_request("download", "file_name, document_id, file_size")
        if not row:
            return
        if not _still_owner(row[0]):
            logger.warning(f"⚠️ download 请求 #{row[0]} 已被回收换手，跳过")
            return
        req_id, chat_id, chat_name, msg_id, _payload, file_name, document_id, file_size = row

        try:
            # 🚨 共用全局去重：该媒体已下载/下载中/待下载 → 跳过不重复下载
            if document_id and is_media_downloaded(str(document_id)):
                conn = _look_db_conn()
                if conn:
                    try:
                        conn.execute(
                            "UPDATE web_requests SET status=?, result=?, updated_at=? WHERE id=?",
                            (REQ_DONE, f"该文件已下载过，已跳过", _now(), req_id),
                        )
                        conn.commit()
                    finally:
                        conn.close()
                logger.info(f"⏭️ Web 单条下载去重跳过: {file_name or msg_id} (doc_id={str(document_id)[:12]}...)")
                return
            # 复用统一引擎：建任务 → 登记文件 → 直接下载（web 类型：文件已登记，不扫描）
            jid = create_job("web", str(chat_id), chat_name or f"群{chat_id}", _engine.SAVED_USER_ID)
            add_task(
                jid, msg_id, chat_id, chat_name or f"群{chat_id}",
                file_name or str(msg_id), file_size or 0, document_id, str(chat_id),
            )
            update_job_status(jid, JOB_DOWNLOADING)
            start_run_job(manager, jid)
            conn = _look_db_conn()
            if conn:
                try:
                    conn.execute(
                        "UPDATE web_requests SET status=?, result=?, updated_at=? WHERE id=?",
                        (REQ_DONE, f"已加入下载队列 (任务 #{jid})", _now(), req_id),
                    )
                    conn.commit()
                finally:
                    conn.close()
            logger.info(f"🌐 Web 下载请求 #{req_id} 已入队 → 任务 #{jid} (群 {chat_id} msg {msg_id})")
        except Exception as e:
            logger.error(f"❌ Web 下载请求处理失败 req_id={req_id}: {e}")
            conn = _look_db_conn()
            if conn:
                try:
                    conn.execute(
                        "UPDATE web_requests SET status=?, result=?, updated_at=? WHERE id=?",
                        (REQ_FAILED, f"下载失败: {e}", _now(), req_id),
                    )
                    conn.commit()
                finally:
                    conn.close()
    except Exception as e:
        logger.error(f"❌ Web 下载请求消费循环异常: {e}")


async def consume_stats_concurrent(manager):
    """并发消费 scan_group_stats：并行统计多个群，大幅提升"更新群文件统计"速度。
    领取后置 RUNNING 并由后台任务统计，不阻塞 drain（避免排在后面的群管理/推广被延迟）。"""
    try:
        if not _web_requests_table_exists():
            return
        # [FIX-20261213-WEB1] 原子领取：原本"先 SELECT 再把整批 UPDATE 成 RUNNING"，
        #   两条 drain 并发时会领到同一批、同群统计两遍。改为 SELECT 后逐条
        #   UPDATE ... AND status=0，只有 rowcount==1 才算抢到，并在显式事务内完成。
        conn = _look_db_conn()
        if conn is None:
            return
        claimed_rows = []
        try:
            conn.execute("BEGIN IMMEDIATE")
            rows = conn.execute(
                "SELECT id, chat_id, payload FROM web_requests WHERE type='scan_group_stats' AND status=? ORDER BY id ASC LIMIT ?",
                (REQ_PENDING, STAT_CONCURRENT),
            ).fetchall()
            for r in rows:
                cur = conn.execute(
                    "UPDATE web_requests SET status=?, updated_at=? WHERE id=? AND status=?",
                    (REQ_RUNNING, _now(), r[0], REQ_PENDING),
                )
                if cur.rowcount == 1:
                    claimed_rows.append(r)
            conn.commit()
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            conn.close()
        if not claimed_rows:
            return
        rows = claimed_rows
        client = manager.mtproto_client.client
        # 后台统计本批，不阻塞执行链
        from core.utils import create_task_safe
        create_task_safe(_bg_stats(manager, rows, client))
    except Exception as e:
        logger.error(f"❌ 并发统计消费异常: {e}")


async def _bg_stats(manager, rows, client):
    """后台并行统计一批群（写 media_cache.group_stats + 置 DONE）。"""
    from telethon.tl.types import InputMessagesFilterPhotos, InputMessagesFilterVideo, InputMessagesFilterDocument

    async def _count(entity, filt, tries=2):
        """[FIX-20261201-P1-2] 带间隔 + FloodWait 退避的计数：
        每群之间留 STAT_GROUP_GAP；撞上 Telegram 限流（FloodWaitError）就等它要求的时间
        再重试一次，而不是把整批统计打死、把请求消费链一起拖垮。"""
        for attempt in range(tries):
            try:
                if STAT_GROUP_GAP > 0:
                    await asyncio.sleep(STAT_GROUP_GAP)
                return (await client_ops.get_messages(client, entity, limit=0, filter=filt)).total or 0
            except Exception as e:
                if type(e).__name__ == "FloodWaitError" and attempt + 1 < tries:
                    wait = min(int(getattr(e, "seconds", 5) or 5), 30)
                    logger.warning(f"⏳ 群统计撞上限流，等 {wait}s 重试一次: {e}")
                    await asyncio.sleep(wait)
                    continue
                raise

    def _finish_req(req_id, st, txt):
        # [FIX-20261213-WEB2] 落终态必须判空 + try/finally：原来 conn 为 None 时
        #   会在 except 分支里再炸一次，请求永久停在 RUNNING（只能等 30 分钟 stale 回收）
        try:
            c = _look_db_conn()
            if c is None:
                logger.error(f"❌ 统计请求 {req_id} 无法落终态：look.db 不可用")
                return
            try:
                c.execute(
                    "UPDATE web_requests SET status=?, result=?, updated_at=? WHERE id=?",
                    (st, txt, _now(), req_id),
                )
                c.commit()
            finally:
                c.close()
        except Exception as e:
            logger.error(f"❌ 统计请求 {req_id} 落终态失败: {e}")

    async def _stat_one(req_id, schat_id, spayload):
        try:
            data = json.loads(spayload or "{}")
            cid = int(data.get("chat_id", schat_id))
            entity = await client_ops.get_entity(client, cid)
            photo = await _count(entity, InputMessagesFilterPhotos())
            video = await _count(entity, InputMessagesFilterVideo())
            doc = await _count(entity, InputMessagesFilterDocument())
            from core import media_cache
            # [FIX-20261213-A3] 原实现裸 INSERT OR REPLACE：主键冲突先删后插，
            #   会把 group_stats 里的 scan_complete（是否已全量扫完）和 unavailable 打回默认值，
            #   导致"统计一下群文件"之后扫描进度被清零、增量下载判断失效。改走统一 upsert 入口。
            media_cache.upsert_group_stats(str(cid), photo, video, 0, doc)
            _finish_req(req_id, REQ_DONE, f"图{photo} 视{video} 文{doc}")
            logger.info(f"📊 单群统计完成 chat_id={cid}: 图{photo} 视{video} 文{doc}")
        except Exception as e:
            logger.error(f"❌ 单群统计失败 req={req_id}: {e}")
            _finish_req(req_id, REQ_FAILED, f"统计失败: {e}")

    try:
        await asyncio.gather(*[_stat_one(r[0], r[1], r[2]) for r in rows])
    except Exception as e:
        logger.error(f"❌ 后台统计异常: {e}")


def register(manager):
    """Web 下载/统计请求执行已改为"写入即触发"（features/gfiles/context.trigger），不再定时轮询。
    本函数保留作为兼容入口，不挂载任何 run_repeating 轮询。"""
    try:
        # 保持回调挂点（mt_downloader 注册的 _restart_job_cb 仍由本模块持有）
        logger.info("🌐 Web 下载/统计请求执行：写入即触发（非轮询）")
    except Exception as e:
        logger.error(f"❌ Web 请求执行初始化失败: {e}")


# ---- 配置热更新（保存后由 core.config_runtime 调用）----
def _refresh_from_env():
    """重算本模块的模块级常量（保存配置后由 core.config_runtime 调用）"""
    global STAT_CONCURRENT, STAT_GROUP_GAP, REQ_HEARTBEAT_SECONDS, REQ_STALE_SECONDS
    STAT_CONCURRENT = int(os.getenv("STAT_CONCURRENT", "4"))        # 每次并行统计的群数
    STAT_GROUP_GAP = float(os.getenv("STAT_GROUP_GAP", "0.4"))      # 相邻两次统计之间的间隔（秒）
    REQ_HEARTBEAT_SECONDS = int(os.getenv("REQ_HEARTBEAT_SECONDS", "20"))   # 心跳刷新间隔
    REQ_STALE_SECONDS = int(os.getenv("REQ_STALE_SECONDS", "240"))         # 心跳超过 4 个周期算失联

try:
    from core.config_runtime import register_refresher as _reg_cfg_rt
    _reg_cfg_rt(_refresh_from_env)
except Exception:  # pragma: no cover
    pass
