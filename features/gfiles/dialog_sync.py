# openbot\features\gfiles\dialog_sync.py
"""
对话列表自动同步（供 Web 面板显示"全部群聊"）。

- 通过 MTProto client.iter_dialogs() 拉取账号的全部对话（群/频道/收藏夹/用户）
- 写入 look.db 的 dialogs 表（web 只读）
- 由 gfiles_manager.register() 挂到 PTB JobQueue：启动后 30 秒首次，之后每 DIALOGS_REFRESH_MIN 分钟刷新
  （默认 30 分钟，可在 .env 配置 DIALOGS_REFRESH_MIN）
- 全程容错：MTProto 未就绪/拉取失败只记日志，不影响 bot 主流程
[FIX-20261024-D-21] 旧文案"7777 Web 查看器"/"look_manager"已更新为"Web 面板"/"gfiles_manager"。
"""
import asyncio
import logging
import os
import sqlite3

from core import client_gate
from core.client_ops import READ_TIMEOUT, get_me as _ops_get_me
from features.gfiles.db import _db_conn

logger = logging.getLogger(__name__)

# 不变量探测器计数：同步把受保护标志位打回默认值的次数（应恒为 0）
DIALOG_FLAG_RESET_COUNT = 0

# [FIX-20261213-SY1/SY2] 单飞锁 + 整段超时：
#   定时 job 与 Web「刷新频道列表」是两条独立触发路径，原来可同时进 sync_dialogs，
#   两个 iter_dialogs 并发跑在同一条 MTProto 连接上（readexactly 撞车）；且整段没有超时，
#   断网时能把 JobQueue 一起挂住。锁用 globals() 保留，跨热重载不清状态。
if "_sync_lock" not in globals():
    _sync_lock = asyncio.Lock()
SYNC_TIMEOUT = int(os.getenv("DIALOG_SYNC_TIMEOUT", "300"))

# 默认刷新间隔（分钟），.env 可覆盖
DEFAULT_REFRESH_MIN = int(os.getenv("DIALOGS_REFRESH_MIN", "30"))
_TYPE_MAP = {
    "Channel": "频道",
    "Chat": "群",
    "User": "用户",
    "Saved": "收藏夹",
}


def _ensure_dialogs_table():
    """确保 dialogs 表存在（幂等，兼容旧库）"""
    conn = _db_conn()
    try:
        conn.execute(
            """CREATE TABLE IF NOT EXISTS dialogs (
                chat_id INTEGER PRIMARY KEY,
                chat_name TEXT,
                chat_type TEXT,
                username TEXT,
                updated_at TEXT
            )"""
        )
        conn.commit()
    finally:
        conn.close()


async def _sync_dialogs_inner(manager):
    """拉取全部对话并写入 dialogs 表（容错：任何异常只记日志）"""
    try:
        if not manager or not manager.mtproto_client or not manager.mtproto_client.client:
            logger.warning("⚠️ MTProto 未就绪，跳过对话列表同步")
            return 0

        if not await manager.mtproto_client.ensure_ready():
            logger.warning("⚠️ MTProto 未就绪，跳过对话列表同步（未登录请先 /mtlogin）")
            return 0

        client = manager.mtproto_client.client
        _ensure_dialogs_table()

        # 提前拿自己的 user_id（收藏夹识别用，避免循环里反复请求）
        try:
            me_id = (await _ops_get_me(client)).id  # [FIX-20261213-SY3] 走 client_ops：读锁 + 限流预算
        except Exception:
            me_id = None

        rows = []
        skipped = 0  # [FIX-20261214-SY5] 单条解析失败计数：不再静默吞掉
        # [FIX-20261213-SY3] 长遍历不占读锁（设计边界），但必须吃一次限流预算
        await client_gate.wait_budget()
        async for dlg in client.iter_dialogs(limit=None):
            try:
                ent = dlg.entity
                chat_id = int(dlg.id)
                # 收藏夹（Saved Messages）：Telethon 里是 User(is_self=True)，
                # type(ent).__name__ 是 "User" 不是 "Saved"，需主动识别
                is_saved = bool(getattr(ent, 'is_self', False)) or (me_id is not None and dlg.id == me_id)
                if is_saved:
                    name = "收藏夹 (Saved Messages)"
                    ctype = "收藏夹"
                else:
                    # 名称：群/频道取 title，用户取 first_name，最后兜底 dlg.name
                    name = (getattr(ent, 'title', None)
                            or getattr(ent, 'first_name', '')
                            or getattr(ent, 'name', '')
                            or "未知")
                    ctype = _TYPE_MAP.get(type(ent).__name__, type(ent).__name__)
                username = getattr(ent, 'username', None)
                rows.append((chat_id, name, ctype, username))
            except Exception as e:
                # [FIX-20261214-SY5] 原实现 except: continue 完全静默，
                #   表现为"某个对话莫名不在列表里但没有任何线索"。
                #   现在逐条留 warning（带 id/名称/异常类型），本轮结束再汇总条数。
                skipped += 1
                logger.warning(
                    f"⚠️ 对话解析失败已跳过: dlg_id={getattr(dlg, 'id', None)} "
                    f"name={getattr(dlg, 'name', '')!r} err={type(e).__name__}: {e}"
                )
                continue

        if skipped:
            logger.warning(f"⚠️ 本轮对话同步共跳过 {skipped} 条解析失败的对话（其余已正常入库）")

        if not rows:
            logger.warning("⚠️ 对话列表为空（可能账号无任何对话）")
            return 0

        from datetime import datetime
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        conn = _db_conn()
        try:
            # [FIX-20261213-A1] 原实现是 INSERT OR REPLACE：主键冲突时先删后插，
            #   会把 web 面板维护的 forward_saved / download_local 打回默认值（监听设置静默丢失）。
            #   改为 ON CONFLICT DO UPDATE，只刷新对话元信息，不碰其他列。
            #   并加前置/后置计数：带监听标志的行数不允许变少，变少即视为不变量被破坏（日志+计数）。
            def _flag_rows(c):
                try:
                    return int(c.execute(
                        "SELECT COUNT(*) FROM dialogs "
                        "WHERE COALESCE(forward_saved,0)<>0 OR COALESCE(download_local,0)<>0"
                    ).fetchone()[0])
                except sqlite3.OperationalError:
                    return -1  # 旧库还没这两列，跳过校验

            flags_before = _flag_rows(conn)
            conn.executemany(
                "INSERT INTO dialogs (chat_id, chat_name, chat_type, username, updated_at) "
                "VALUES (?, ?, ?, ?, ?) "
                "ON CONFLICT(chat_id) DO UPDATE SET "
                "chat_name=excluded.chat_name, "
                "chat_type=excluded.chat_type, "
                "username=excluded.username, "
                "updated_at=excluded.updated_at",
                [(cid, n, t, u, now) for (cid, n, t, u) in rows]
            )
            conn.commit()

            # [FIX-20261213-SY4] 清理"幽灵条目"：退群/被踢/删对话后，dialogs 表原来只 upsert 不删除，
            #   Web"全部群聊"、/id、搜好友会一直看到已经不存在的群。
            #   只在整轮 iter_dialogs 完整跑完（走到这里说明没超时/没整体异常）且 rows 非空时执行，
            #   避免半截数据把仍然存在的对话误删。需要时可 DIALOG_PRUNE_OFF=1 关闭。
            removed = 0
            if rows and os.getenv("DIALOG_PRUNE_OFF", "0") != "1":
                try:
                    ids = {r[0] for r in rows}
                    existing = [r[0] for r in conn.execute("SELECT chat_id FROM dialogs").fetchall()]
                    stale = [cid for cid in existing if cid not in ids]
                    for _i in range(0, len(stale), 200):
                        chunk = stale[_i:_i + 200]
                        conn.executemany("DELETE FROM dialogs WHERE chat_id=?",
                                         [(x,) for x in chunk])
                        removed += len(chunk)
                    conn.commit()
                    if removed:
                        logger.info(f"🧹 已清理退群/失效对话 {removed} 条")
                except Exception as _e:
                    logger.warning(f"⚠️ 清理幽灵对话失败（不影响本轮同步）: {_e}")

            flags_after = _flag_rows(conn)
            if flags_before > 0 and flags_after < flags_before:
                global DIALOG_FLAG_RESET_COUNT
                DIALOG_FLAG_RESET_COUNT += 1
                logger.error(
                    f"🚨 不变量被破坏：同步后带监听标志的对话数从 {flags_before} 降到 {flags_after}"
                    f"（dialog_flag_reset_total={DIALOG_FLAG_RESET_COUNT}）"
                )
        finally:
            conn.close()

        logger.info(f"✅ 对话列表已同步：{len(rows)} 个对话（群/频道/用户）")
        return len(rows)
    except Exception as e:
        logger.error(f"❌ 对话列表同步失败: {e}", exc_info=True)
        return 0


async def sync_dialogs(manager):
    """对外入口：单飞 + 整段超时（SY1/SY2 修复）"""
    if _sync_lock.locked():
        logger.warning("⏭️ 已有一次对话同步在进行，跳过本次（防两条触发并发打同一连接）")
        return 0
    async with _sync_lock:
        try:
            return await asyncio.wait_for(_sync_dialogs_inner(manager), timeout=SYNC_TIMEOUT)
        except asyncio.TimeoutError:
            logger.warning(f"⏱️ 对话同步超时（>{SYNC_TIMEOUT}s），本轮放弃")
            return 0
        except Exception as e:
            logger.error(f"❌ 对话同步异常: {e}", exc_info=True)
            return 0


def register_dialog_sync(manager):
    """挂载定时同步：启动后 30 秒首次，之后每 N 分钟刷新（PTB JobQueue / APScheduler）"""
    try:
        job_queue = manager.bot_app.job_queue
        if job_queue is None:
            logger.warning("⚠️ JobQueue 不可用，对话列表不会自动刷新（手动 /look dialogs_sync 也无法触发）")
            return

        interval_min = int(manager.config.get("DIALOGS_REFRESH_MIN", DEFAULT_REFRESH_MIN) or DEFAULT_REFRESH_MIN)
        interval_sec = max(60, interval_min * 60)  # 下限 1 分钟，防误配

        async def _sync_job(context):
            m = context.bot_data.get('manager')
            if m:
                await sync_dialogs(m)

        # [FIX-20261209-B4] 命名 + 先摘旧的：原来每次热重载都新加一个同步任务，
        #   最后好几个 Job 同时扫 dialogs、写同一张表。
        for _old_job in job_queue.get_jobs_by_name("gfiles_dialog_sync"):
            _old_job.schedule_removal()
        job_queue.run_repeating(_sync_job, interval=interval_sec, first=30.0,
                                name="gfiles_dialog_sync")
        logger.info(f"🗓️ 对话列表自动同步已挂载：首次 30 秒后，之后每 {interval_min} 分钟刷新")
    except Exception as e:
        logger.error(f"❌ 对话列表定时同步挂载失败: {e}")


# ---- 配置热更新（保存后由 core.config_runtime 调用）----
def _refresh_from_env():
    """重算本模块的模块级常量（保存配置后由 core.config_runtime 调用）"""
    global SYNC_TIMEOUT, DEFAULT_REFRESH_MIN
    SYNC_TIMEOUT = int(os.getenv("DIALOG_SYNC_TIMEOUT", "300"))
    DEFAULT_REFRESH_MIN = int(os.getenv("DIALOGS_REFRESH_MIN", "30"))

try:
    from core.config_runtime import register_refresher as _reg_cfg_rt
    _reg_cfg_rt(_refresh_from_env)
except Exception:  # pragma: no cover
    pass
