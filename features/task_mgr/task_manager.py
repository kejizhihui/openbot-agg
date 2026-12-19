#openbot\features\task_mgr\task_manager.py
"""
任务管理插件（独立插件）
- 命令：/dls /dl_stop /dl_continue /dl_no /dl_clear
- 职责：任务列表查看、任务控制（停/续/删）、清理已完成任务记录

架构约束（core 系统 / features 软件）：
  本插件只依赖 core，不 import 任何其它插件。
  任务表读写走 core.database；任务控制走 core 控制总线（core.download_engine.control_job），
  由下载插件注册的执行器真正干活（收藏夹/群监听的运行状态留在下载插件里）。
"""
import logging
from telegram import Update
from telegram.ext import ContextTypes, CommandHandler

from core.command_registry import register_handler
from core.utils import is_admin
from core.database import (
    JOB_CANCELLED, JOB_DONE, JOB_DOWNLOADING, JOB_LISTENING,
    JOB_PENDING, JOB_SCANNING, JOB_WAIT_DL,
    TASK_DONE, TASK_DOWNLOADING, TASK_FAILED, TASK_PENDING,
    _db_conn, delete_job, format_size, format_speed, get_job, get_job_stats,
    list_jobs, status_text, type_text,
)
from core.download_engine import job_runtime, control_job

logger = logging.getLogger(__name__)

__MODULE_NAME__ = "任务管理"


# ===================== /dls 任务列表与详情 =====================
async def handle_dls(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/dls [#xxx] - 列出所有任务，或查看指定任务详情"""
    manager = getattr(handle_dls, "manager", None) or context.bot_data.get('manager')
    if not manager or not is_admin(update.effective_user.id, manager.config):
        return
    # 查看指定任务详情
    if context.args and context.args[0].startswith("#"):
        try:
            jid = int(context.args[0].lstrip("#"))
        except Exception:
            return await update.message.reply_text("⚠️ 任务编号格式错误，用法: /dls #123")

        job = get_job(jid)
        if not job:
            return await update.message.reply_text(f"⚠️ 任务 #{jid} 不存在")

        stats = get_job_stats(jid)
        rt = job_runtime.get(jid, {})

        lines = [
            f"📋 <b>任务 #{jid} 详情</b>",
            f"━━━━━━━━━━━━━━━",
            f"类型: {type_text(job['type'])}",
            f"来源: {job['source']}",
            f"筛选: {job['tag']}",
            f"状态: {status_text(job['status'])}",
            f"创建时间: {job['created_at']}",
            f"━━━━━━━━━━━━━━━",
        ]

        # 扫描中：显示实时扫描进度（media_scanner 每50条回调更新）
        if job["status"] == JOB_SCANNING:
            sc = job.get("scan_scanned", 0) or 0
            st = job.get("scan_total", 0) or 0
            si = job.get("scan_identified", 0) or 0
            lines.append(f"🔍 <b>扫描进度:</b>")
            if st > 0:
                lines.append(f"  已拉取 {sc}/{st} 条消息（识别 {si} 个文件）")
            else:
                lines.append(f"  已拉取 {sc} 条消息（识别 {si} 个文件，正在统计总量...）")
            lines.append(f"━━━━━━━━━━━━━━━")

        lines.append(f"📊 <b>文件统计:</b>")
        lines.append(f"  总计: {stats['total']}")
        lines.append(f"  ✅ 已完成: {stats['done']}")
        lines.append(f"  ⬇️ 下载中: {stats.get('downloading', 0)}")
        lines.append(f"  ⏳ 待下载: {stats['pending']}")
        lines.append(f"  ❌ 失败: {stats['failed']}")
        # ★ [FIX-20261213-B7] 原标签写「已删除」，实际含"源文件失效"与"全局去重跳过"两种，
        #   容易读成"下载的文件被删了"；改为如实的「跳过(重复/失效)」
        _dup = stats.get('dup_skip', 0)
        _sk_label = f"⚠️ 跳过: {stats.get('skipped', 0)}"
        if _dup:
            _sk_label += f"（其中去重跳过 {_dup}）"
        lines.append(f"  {_sk_label}")

        # 下载速度信息（仅下载中）
        if job["status"] == JOB_DOWNLOADING and rt:
            speed = rt.get("speed", 0)
            current_file = rt.get("current_file", "")
            downloaded = rt.get("downloaded", 0)
            lines.extend([
                f"━━━━━━━━━━━━━━━",
                f"⚡ <b>实时下载:</b>",
                f"  当前文件: {current_file[:40]}",
                f"  下载速度: {format_speed(speed)}",
                f"  已下载: {format_size(downloaded)}",
            ])

        # 最近10个文件
        # [FIX-20261024-E-04] try/finally 防连接泄漏
        conn = _db_conn()
        try:
            recent = conn.execute("SELECT file_name, status FROM tasks WHERE jid = ? ORDER BY tid DESC LIMIT 10", (jid,)).fetchall()
        finally:
            conn.close()
        if recent:
            lines.append(f"━━━━━━━━━━━━━━━")
            lines.append(f"📁 <b>最近文件:</b>")
            for fname, fstatus in recent:
                icon = {TASK_PENDING: "⏳", TASK_DOWNLOADING: "⬇️", TASK_DONE: "✅", TASK_FAILED: "❌"}.get(fstatus, "?")
                lines.append(f"  {icon} {fname[:50]}")

        return await update.message.reply_text("\n".join(lines), parse_mode="HTML")

    # 列出所有任务
    jobs = list_jobs()
    if not jobs:
        return await update.message.reply_text("📭 当前没有下载任务")

    # ── 转发自动下载引擎状态（原 /at 并入 /dls）──
    auto_jobs = [j for j in jobs if j["type"] == "auto"]
    auto_total = len(auto_jobs)
    auto_done = sum(1 for j in auto_jobs if j["status"] == JOB_DONE)
    auto_active = auto_total - auto_done

    lines = [
        "🛡️ <b>转发自动下载引擎</b>",
        "● 状态: 🟢 运行中（转发消息给机器人自动下载）",
        f"● 任务统计: 总计 {auto_total} | 进行中 {auto_active} | 已完成 {auto_done}",
        "━━━━━━━━━━━━━━━",
        "📑 <b>所有下载任务</b>",
        "━━━━━━━━━━━━━━━",
    ]
    for job in jobs:
        stats = get_job_stats(job["jid"])
        rt = job_runtime.get(job["jid"], {})
        speed_info = f" | {format_speed(rt.get('speed',0))}" if job["status"] == JOB_DOWNLOADING and rt.get("speed",0) > 0 else ""
        lines.append(
            f"<code>#{job['jid']}</code> | {type_text(job['type'])} | {status_text(job['status'])} | "
            f"{stats['done']}/{stats['total']}{speed_info}\n"
            f"  └ {job['source'][:50]} | 筛选: {job['tag'][:30]}"
        )

    lines.append("\n💡 用 /dls #编号 查看任务详情和下载速度")
    await update.message.reply_text("\n".join(lines), parse_mode="HTML")


# ===================== /dl_stop /dl_continue /dl_no 任务控制 =====================
# 控制动作本身由下载插件注册的执行器完成（经 core 控制总线转发），
# 因为停/续/删涉及收藏夹监听、群监听、任务重启等下载插件的运行状态。
async def handle_dl_control(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """统一处理 /dl_stop /dl_continue /dl_no，基于任务编号；无参数 /dl_stop 一键停止所有活动任务"""
    manager = getattr(handle_dl_control, "manager", None) or context.bot_data.get('manager')
    if not manager or not is_admin(update.effective_user.id, manager.config):
        return
    try:
        raw = (update.effective_message.text or "").lower()
        logger.info(f"📥 控制命令被调用: {update.effective_message.text}, args={context.args}")

        # 无参数兜底：/dl_stop 一键停止所有活动任务（待扫描/扫描中/待下载/下载中/监听中）
        if not context.args:
            if "stop" in raw:
                return await _dl_stop_all(manager, update)
            return await update.message.reply_text("💡 用法: /dl_stop #编号 | /dl_continue #编号 | /dl_no #编号")

        jid_str = context.args[0].lstrip("#")
        try:
            jid = int(jid_str)
        except Exception:
            return await update.message.reply_text("⚠️ 任务编号格式错误")

        # [FIX-20261024-E-12] 精确匹配命令名（原 "no" in raw 子串匹配脆弱，易误路由）
        cmd = raw.split()[0] if raw else ""
        if cmd.endswith("stop") or "stop" in cmd:
            action = "stop"
        elif cmd.endswith("continue") or "continue" in cmd:
            action = "continue"
        elif cmd.endswith("no") or "no" in cmd:
            action = "delete"
        else:
            return await update.message.reply_text("⚠️ 未知控制命令")

        # 经 core 控制总线转发给下载插件注册的执行器
        ok, msg = await control_job(manager, jid, action, update)
        await update.message.reply_text(msg)

    except Exception as e:
        logger.error(f"❌ 控制命令处理失败: {e}", exc_info=True)
        try:
            await update.message.reply_text(f"❌ 命令处理失败: {e}")
        except Exception:
            pass


async def _dl_stop_all(manager, update):
    """无参数 /dl_stop：停止所有活动任务（待扫描/扫描中/待下载/下载中/监听中），返回汇总。"""
    active = (JOB_PENDING, JOB_SCANNING, JOB_WAIT_DL, JOB_DOWNLOADING, JOB_LISTENING)
    jobs = list_jobs()
    targets = [j for j in jobs if j.get("status") in active]
    if not targets:
        return await update.message.reply_text("📭 当前没有进行中的任务需要停止")
    stopped = 0
    msgs = []
    for j in targets:
        try:
            ok, msg = await control_job(manager, j["jid"], "stop", update)
        except Exception as e:
            ok, msg = False, f"❌ {e}"
        if ok:
            stopped += 1
        msgs.append(f"  #{j['jid']}（{j.get('type')}）{msg}")
    reply = f"⏸ <b>已停止 {stopped}/{len(targets)} 个活动任务</b>\n" + "\n".join(msgs)
    return await update.message.reply_text(reply, parse_mode="HTML")


# ===================== /dl_clear 清理已完成任务 =====================
async def handle_dl_clear(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/dl_clear - 清理所有已完成的任务记录"""
    manager = getattr(handle_dl_clear, "manager", None) or context.bot_data.get('manager')
    if not manager or not is_admin(update.effective_user.id, manager.config):
        return

    # 统计已完成的任务
    # [FIX-20261024-E-04] try/finally 防连接泄漏
    conn = _db_conn()
    try:
        done_jobs = conn.execute("SELECT jid FROM jobs WHERE status = ?", (JOB_DONE,)).fetchall()
        cancelled_jobs = conn.execute("SELECT jid FROM jobs WHERE status = ?", (JOB_CANCELLED,)).fetchall()
    finally:
        conn.close()

    to_delete = [j[0] for j in done_jobs] + [j[0] for j in cancelled_jobs]

    if not to_delete:
        return await update.message.reply_text("📭 没有已完成或已取消的任务需要清理")

    # 删除任务及其文件记录
    for jid in to_delete:
        delete_job(jid)

    await update.message.reply_text(
        f"🧹 <b>已清理任务记录</b>\n"
        f"━━━━━━━━━━━━━━━\n"
        f"✅ 已完成: {len(done_jobs)} 个\n"
        f"❌ 已取消: {len(cancelled_jobs)} 个\n"
        f"━━━━━━━━━━━━━━━\n"
        f"共删除 {len(to_delete)} 个任务记录",
        parse_mode="HTML"
    )


# ===================== 注册入口 =====================
def register(manager):
    # 绑定 manager
    handle_dls.manager = manager
    handle_dl_control.manager = manager
    handle_dl_clear.manager = manager

    # 注册命令
    register_handler(CommandHandler("dls", handle_dls), __name__)
    register_handler(CommandHandler("dl_stop", handle_dl_control), __name__)
    register_handler(CommandHandler("dl_continue", handle_dl_control), __name__)
    register_handler(CommandHandler("dl_no", handle_dl_control), __name__)
    register_handler(CommandHandler("dl_clear", handle_dl_clear), __name__)

    logger.info(f"✅ [{__MODULE_NAME__}] V1.0 任务管理插件已就绪（/dls /dl_stop /dl_continue /dl_no /dl_clear）")
