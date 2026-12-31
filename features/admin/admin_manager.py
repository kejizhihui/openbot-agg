#openbot\features\admin\admin_manager.py
"""
【Admin 插件】用户管理（V4.0 权限体系版）

命令（5 个，其中 /cancel 为 /czbot 的取消入口）：
  /admins       - 👥 查看当前管理团队列表及权限等级（所有用户可用）
  /add_admin    - 👑 添加普通管理员权限（仅超管）
  /remove_admin - 🗑️ 移除普通管理员权限（仅超管）
  /czbot        - ♻️ 重置 bot 全部配置（验证码二次确认，仅超管）
  /cancel       - ✖️ 取消正在进行的 /czbot 重置（也监听"取消"文本）

权限模型（core/permission.py）：
  三档：owner（所有者/超管）/ admin（普通管理员）/ user（其它用户）
  数据源：.env（ADMIN_ID/ADMIN_LIST）∪ download/admin_permissions.json（web 配置）
  /gban /gunban 已移除（命令收敛），BAN_LIST 保留在 .env，全局拉黑拦截仍生效

本插件职责：
  - 4 个管理命令 + czbot 重置对话
  - 挂载全局权限网关 PermGuardHandler（group=-1，先于所有命令执行，系统级跨热重载保留）
  - 挂载全局拉黑拦截 BanGuardHandler（.env BAN_LIST 手动配置仍生效）
"""
import logging
import os
import random
import shutil
import sys
import time
from telegram import Update
from telegram.ext import ContextTypes, CommandHandler, ConversationHandler, MessageHandler, filters, BaseHandler, ApplicationHandlerStop
from core.command_registry import register_handler, register_system_handler
from core.utils import is_banned
from core.permission import (
    is_owner, get_owners, get_admins, user_level,
    load_perms, save_perms, PermGuardHandler,
)

logger = logging.getLogger(__name__)

__MODULE_NAME__ = "用户管理"


def _get_ban_list(config):
    """读取 BAN_LIST（全局拉黑）并解析为整数列表"""
    raw = config.get("BAN_LIST", "") if config else ""
    if not raw:
        return []
    try:
        return [int(x.strip()) for x in str(raw).split(",") if x.strip()]
    except (ValueError, TypeError):
        return []


# --- 业务处理器 ---

async def handle_add_admin(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """添加普通管理员权限（仅超管）"""
    manager = getattr(handle_add_admin, "manager", None) or context.bot_data.get('manager')
    config = manager.config

    if not is_owner(update.effective_user.id, config):
        await update.message.reply_text("❌ 仅超级管理员可操作！")
        return

    if not context.args:
        await update.message.reply_text("💡 用法：/add_admin 用户ID")
        return

    try:
        new_id = int(context.args[0])
    except ValueError:
        await update.message.reply_text("⚠️ ID 必须是纯数字")
        return

    perms = load_perms() or {}
    owners = perms.get("owners") or []
    admins = [int(x) for x in (perms.get("admins") or [])]
    cmds = perms.get("cmds") or {}
    env_owners = get_owners(config)
    env_admins = get_admins(config)

    if new_id in owners or new_id in env_owners or new_id in env_admins:
        await update.message.reply_text("ℹ️ 该用户已是超管/管理员，无需重复添加")
        return
    if new_id in admins:
        await update.message.reply_text("ℹ️ 该用户已在管理员列表中")
        return

    admins.append(new_id)
    save_perms(owners, admins, cmds)
    await update.message.reply_text(f"✅ 已添加管理员: `{new_id}`（权限即时生效）", parse_mode="Markdown")
    logger.info(f"超管 {update.effective_user.id} 添加了新管理员 {new_id}")


async def handle_remove_admin(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """移除普通管理员权限（仅超管）"""
    manager = getattr(handle_remove_admin, "manager", None) or context.bot_data.get('manager')
    config = manager.config

    if not is_owner(update.effective_user.id, config):
        await update.message.reply_text("❌ 仅超级管理员可操作！")
        return

    if not context.args:
        await update.message.reply_text("💡 用法：/remove_admin 用户ID")
        return

    try:
        target_id = int(context.args[0])
    except ValueError:
        await update.message.reply_text("⚠️ ID 必须是纯数字")
        return

    if target_id == update.effective_user.id:
        await update.message.reply_text("⚠️ 不能移除自己的权限")
        return

    perms = load_perms() or {}
    owners = perms.get("owners") or []
    admins = [int(x) for x in (perms.get("admins") or [])]
    cmds = perms.get("cmds") or {}

    # .env 里的管理员提示直接改 .env
    # 注意：只判断 .env 里的 ADMIN_LIST，不要用 get_admins()（那个是合集，会把 json 里的也算进去）
    env_admin_list = set()
    if config:
        raw = config.get("ADMIN_LIST", "")
        if raw:
            try:
                env_admin_list = {int(x.strip()) for x in str(raw).split(",") if x.strip()}
            except (ValueError, TypeError):
                pass
    
    if target_id in env_admin_list:
        await update.message.reply_text(f"ℹ️ 该用户是 .env ADMIN_LIST 中的管理员，请直接修改 .env 移除")
        return

    if target_id not in admins:
        await update.message.reply_text("ℹ️ 该用户不在管理员列表中")
        return

    admins.remove(target_id)
    save_perms(owners, admins, cmds)
    await update.message.reply_text(f"✅ 已移除管理员: `{target_id}`（权限即时生效）", parse_mode="Markdown")
    logger.info(f"超管 {update.effective_user.id} 移除了管理员 {target_id}")


async def handle_admins(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """查看管理团队列表（所有用户可用）"""
    manager = getattr(handle_admins, "manager", None) or context.bot_data.get('manager')
    config = manager.config

    owners = sorted(get_owners(config))
    admins = sorted(get_admins(config))
    ban_list = _get_ban_list(config)
    lv = user_level(update.effective_user.id, config)
    lv_icon = {"owner": "👑 超级管理员", "admin": "🛡️ 普通管理员", "user": "👤 普通用户"}[lv]

    msg = (
        f"━━━━━━━━━━━━━━━\n"
        f"👑 **超级管理员**（{len(owners)}人）：\n"
    )
    if owners:
        msg += "\n".join([f"  • `{x}`" for x in owners]) + "\n"
    else:
        msg += "  （未配置，请在 .env 填写 ADMIN_ID）\n"
    msg += f"🛠️ **普通管理员**（{len(admins)}人）：\n"
    if admins:
        msg += "\n".join([f"  • `{x}`" for x in admins]) + "\n"
    else:
        msg += "  （暂无）\n"
    if ban_list:
        msg += f"🚫 **全局拉黑**（{len(ban_list)}人）：\n" + "\n".join([f"  • `{x}`" for x in ban_list]) + "\n"
    msg += f"━━━━━━━━━━━━━━━\n你的权限等级：**{lv_icon}**\n"
    msg += "💡 命令权限由 Web 管理页配置（http://127.0.0.1:7777/admin）"
    await update.message.reply_text(msg, parse_mode="Markdown")


class BanGuardHandler(BaseHandler):
    """全局拉黑拦截（.env BAN_LIST 手动配置仍生效）：
    check_update 非拉黑返回 None → 不匹配；拉黑用户返回 True → 静默忽略。"""

    handler_group = -2  # plugin_scanner 重挂时按此组挂载（-2=先拦截，命令在 -1）

    def __init__(self, manager):
        self._manager = manager
        super().__init__(callback=self._guard)

    async def _guard(self, update, context):
        raise ApplicationHandlerStop

    def check_update(self, update):
        user = update.effective_user
        if user and self._manager and is_banned(user.id, self._manager.config):
            logger.info(f"🚫 已拦截拉黑用户 {user.id} 的消息")
            return True
        return None


# ===================== /czbot 重置 Bot（恢复出厂设置）=====================
# 流程：/czbot → 仅超管 → 显示清单+随机验证码 → 回复验证码执行 / 回复"取消"中止 / 120秒超时自动取消
CZ_KEY = "czbot_verify"
CZ_TTL = int(os.getenv("ADMIN_CZ_TTL", "120"))
# [2026-12-08] 刚在确认对话里回过一次"取消/过期"时打标记，避免全局"取消"兜底重复再回一条
CZ_QUIET_KEY = "czbot_cancel_quiet"
CZ_QUIET_SEC = int(os.getenv("ADMIN_CZ_QUIET", "6"))


def _cz_build_reset_msg(code):
    return (
        "⚠️ 确认重置 Bot（恢复出厂设置）\n"
        "━━━━━━━━━━━━━━━\n"
        "将执行以下操作：\n"
        "1. 配置 .env 备份到 <code>data/env.bak</code>（<b>不覆盖</b> .env，bot 能继续启动）\n"
        "2. data 下全部数据库删除（含 system_status.db），启动后按表结构重建空库\n"
        "3. 登录态 sessions/openbot.session 删除（需重新 /mtlogin）\n"
        "4. logs 全部日志清空\n"
        "5. download 已下载内容全部删除\n"
        "6. __pycache__ 全部删除\n"
        "7. admin 权限配置（超管/管理员/命令权限矩阵）清空\n"
        "8. 停止运行中的扫描/下载/转发/群管理监听，随后进程自动重启\n"
        "━━━━━━━━━━━━━━━\n"
        f"请在 {CZ_TTL} 秒内回复验证码 <code>{code}</code> 执行重置；\n"
        "回复 <b>取消</b> 中止。超时自动取消。\n"
        "⚠️ 重置会清掉登录态与全部数据，且不可撤销。"
    )


async def _cz_do_reset(manager, by_uid=None):
    """第一阶段：断 MTProto → 备份 .env 到 data/env.bak → 落重置标记。
    真正的删除由 core/reset_worker.py 在下次进程启动时执行（此时无连接、无线程）。
    返回 (ok_list, fail_list)。"""
    ok, fail = [], []

    # 1. 断开 MTProto（停掉扫描/下载/转发）
    try:
        if manager and manager.mtproto_client:
            await manager.mtproto_client.stop()
            ok.append("已断开 MTProto，运行中扫描/下载/转发已停止")
        else:
            ok.append("MTProto 未就绪（跳过断开）")
    except Exception as e:
        fail.append(f"断开 MTProto 失败: {e}")

    # 2. .env 备份到挂载目录（原来写在容器层，宿主看不到、重启即丢）
    base = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    env = os.path.join(base, ".env")
    bak = os.path.join(base, "data", "env.bak")
    try:
        os.makedirs(os.path.dirname(bak), exist_ok=True)
        if os.path.exists(env) and os.path.getsize(env) > 0:
            shutil.copy2(env, bak)
            ok.append("配置已备份到 data/env.bak（.env 未覆盖，bot 可继续启动）")
        else:
            ok.append(".env 不存在（跳过备份）")
    except Exception as e:
        fail.append(f".env 备份失败: {e}")

    # 3. 落标记：重启后由 core/reset_worker.py 执行删除
    try:
        from core.reset_worker import write_marker
        write_marker(by_uid)
        ok.append("已写入重置标记，重启后清理数据库/登录态/日志/下载")
    except Exception as e:
        fail.append(f"写入重置标记失败: {e}")

    return ok, fail


def _cz_restart_process(delay=1.2):
    """原进程原地重启（os.execv 换掉进程镜像，容器不用重启、不依赖 restart 策略）。
    新进程启动时看到标记 → 无连接状态下删库 → 正常起 bot。"""
    try:
        import time as _t
        _t.sleep(delay)
        for h in logging.getLogger().handlers:
            try:
                h.flush()
            except Exception:
                pass
        base = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        exe, script = sys.executable, os.path.join(base, "main.py")
        logger.warning("♻️ 重置标记已落，执行进程原地重启：%s %s", exe, script)
        os.chdir(base)
        os.execv(exe, [exe, script])
    except Exception as e:
        logger.error("❌ 进程重启失败，请手动重启容器：%s", e)


async def handle_czbot(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/czbot - 重置 bot 全部配置（验证码二次确认，仅超管）"""
    logger.info("📩 /czbot 收到，user=%s", update.effective_user.id)
    manager = getattr(handle_czbot, "manager", None) or context.bot_data.get('manager')
    if not manager:
        await update.message.reply_text("❌ 系统未就绪")
        return
    if not is_owner(update.effective_user.id, manager.config):
        await update.message.reply_text("❌ 仅超级管理员可操作！")
        return
    code = "%06d" % random.randint(0, 999999)
    context.user_data[CZ_KEY] = {
        "code": code,
        "exp": time.time() + CZ_TTL,
        "uid": update.effective_user.id,
        "chat_id": update.effective_chat.id,
    }
    await update.message.reply_text(_cz_build_reset_msg(code), parse_mode="HTML")
    logger.info("✅ /czbot 验证码已生成并发送")
    return 0  # 进入确认态（必须返回 state，否则 conversation 不会建立）


async def handle_cz_verify(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """验证码确认态：正确→执行重置；"取消"→中止；其它→继续等"""
    logger.info("📩 czbot 验证态收到文本: %r user=%s", (update.message.text or "")[:20], update.effective_user.id)
    info = context.user_data.get(CZ_KEY)
    if not info:
        await update.message.reply_text("ℹ️ 没有待确认的重置请求，请先发 /czbot")
        return ConversationHandler.END
    if update.effective_user.id != info["uid"]:
        await update.message.reply_text("❌ 非请求者本人，操作无效")
        return
    if time.time() > info["exp"]:
        context.user_data.pop(CZ_KEY, None)
        context.user_data[CZ_QUIET_KEY] = time.time()
        await update.message.reply_text("⏰ 验证码已过期，重置已取消。如需重置请重新发 /czbot")
        return ConversationHandler.END
    text = (update.message.text or "").strip()
    if text == "取消":
        context.user_data.pop(CZ_KEY, None)
        context.user_data[CZ_QUIET_KEY] = time.time()
        await update.message.reply_text("❌ 已取消重置，未做任何改动")
        return ConversationHandler.END
    if text != info["code"]:
        remain = int(info["exp"] - time.time())
        await update.message.reply_text(
            f"⚠️ 验证码错误，请重新回复验证码，或回复“取消”中止（剩余 {remain} 秒）"
        )
        return
    # 验证通过 → 第一阶段：断 MTProto + 备份 .env + 落标记
    manager = getattr(handle_cz_verify, "manager", None) or context.bot_data.get('manager')
    context.user_data.pop(CZ_KEY, None)
    status = await update.message.reply_text("🔄 正在重置，请稍候...")
    try:
        ok, fail = await _cz_do_reset(manager, update.effective_user.id)
    except Exception as e:
        ok, fail = [], [str(e)]
    lines = ["✅ 重置已执行" if not fail else "⚠️ 重置已执行（部分失败）", "━━━━━━━━━━━━━━━"]
    lines += ["✅ " + x for x in ok]
    lines += ["❌ " + x for x in fail]
    lines += [
        "━━━━━━━━━━━━━━━",
        "♻️ 进程马上原地重启，重启后再执行清理：",
        "   全部数据库 / 登录态 / 日志 / 下载内容 / 权限矩阵 / __pycache__",
        "• .env 未改动，已备份到 data/env.bak",
        "• 重启后约 20 秒恢复，需要 /mtlogin 重新登录 MTProto",
    ]
    try:
        await status.edit_text("\n".join(lines))
    except Exception:
        await update.message.reply_text("\n".join(lines))

    # 第二阶段：原地重启进程（新进程启动时无连接，安全删库）
    try:
        from core.reset_worker import has_marker
        if has_marker():
            _cz_restart_process()
        else:
            logger.error("❌ 未写入重置标记，取消重启（未做任何删除）")
    except Exception as e:
        logger.error("❌ 重启前检查失败: %s", e)
    return ConversationHandler.END


async def handle_cz_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/cancel - 取消重置"""
    context.user_data.pop(CZ_KEY, None)
    context.user_data[CZ_QUIET_KEY] = time.time()
    await update.message.reply_text("❌ 已取消重置，未做任何改动")
    return ConversationHandler.END


async def handle_global_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """全局兜底：没有进行中的重置对话时输入"取消"，给出明确反馈（避免被登录流程静默吞掉）

    [2026-12-08] 若确认对话刚刚已经回过"已取消/已过期"，这里不再重复回一条。
    """
    q = context.user_data.get(CZ_QUIET_KEY)
    if q and time.time() - q < CZ_QUIET_SEC:
        return
    await update.message.reply_text("ℹ️ 当前没有待确认的重置操作。如需重置请发 /czbot")


async def cz_timeout_cb(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """120 秒超时回调：主动提示重置已取消（不静默）"""
    info = context.user_data.get(CZ_KEY) or {}
    chat_id = info.get("chat_id") or (update.effective_chat.id if update and update.effective_chat else None)
    context.user_data.pop(CZ_KEY, None)
    if chat_id:
        try:
            await context.bot.send_message(
                chat_id, "⏰ 验证码已过期，重置已自动取消。如需重置请重新发 /czbot"
            )
        except Exception:
            pass
    logger.info("⏰ czbot 验证码超时，重置已取消")


# ===================== 统一注册入口 =====================

def register(manager):
    handlers = [
        handle_add_admin, handle_remove_admin, handle_admins,
        handle_czbot, handle_cz_verify, handle_cz_cancel
    ]

    for h in handlers:
        h.manager = manager

    # 首次启动：无权限配置时自动生成默认矩阵（owner 全开 / admin 除危险命令 / user 仅白名单）
    try:
        from core.permission import ensure_default_perms
        ensure_default_perms()
    except Exception as e:
        logger.warning(f"⚠️ 默认权限矩阵初始化失败: {e}")

    # 全局拉黑拦截器：自定义 Handler（check_update 只匹配拉黑用户），
    # group=-1 挂载且非拉黑返回 None，不干扰任何命令/文本 handler
    ban_guard = BanGuardHandler(manager)
    try:
        manager.bot_app.add_handler(ban_guard, group=-1)
        register_system_handler(ban_guard, "admin:ban_guard")
        logger.info("🚫 全局拉黑拦截器已挂载（group=-1，仅拦截拉黑用户）")
    except Exception as e:
        logger.error(f"❌ 全局拉黑拦截器挂载失败: {e}")

    # 全局权限网关：命令权限矩阵拦截（group=-1，先于所有命令执行，系统级跨热重载保留）
    try:
        perm_guard = PermGuardHandler(manager)
        manager.bot_app.add_handler(perm_guard, group=-1)
        register_system_handler(perm_guard, "admin:perm_guard")
        logger.info("🔐 命令权限网关已挂载（group=-1，三档权限矩阵）")
    except Exception as e:
        logger.error(f"❌ 命令权限网关挂载失败: {e}")

    # [2026-12-30] /admins /add_admin /remove_admin 三条聊天命令已下线（网页 /admin 权限管理页等价，且更全）
    #   函数保留（内部逻辑与守卫仍用），只是不再注册成命令；要恢复就还原这三行。
    logger.info("ℹ️ 管理员查看/增删命令已下线，统一走网页 /admin")

    # /czbot 重置：验证码确认对话
    # - handle_czbot 必须 return 0 进入确认态（返回 None 则 conversation 不建立，后续"取消"无反馈）
    # - conversation_timeout=CZ_TTL + TIMEOUT 态：120 秒超时主动执行 cz_timeout_cb 提示"重置已取消"（不静默）
    # - allow_reentry：超时后可重发 /czbot 重新进入
    cz_conv = ConversationHandler(
        entry_points=[CommandHandler("czbot", handle_czbot)],
        states={
            0: [MessageHandler(filters.TEXT & ~filters.COMMAND, handle_cz_verify)],
            ConversationHandler.TIMEOUT: [MessageHandler(filters.ALL, cz_timeout_cb)],
        },
        fallbacks=[CommandHandler("cancel", handle_cz_cancel)],
        per_chat=True,
        allow_reentry=True,
        conversation_timeout=CZ_TTL,
    )
    # [FIX-20261024-E-01] cz_conv 提组到 -1：未知命令兜底 group=-1 先命中回复"未知命令"，
    # 原 cz_conv 在 group=0 会导致双重回复（先"未知命令"再弹验证码）。
    from core.command_registry import set_handler_group
    set_handler_group(cz_conv, -1)
    register_handler(cz_conv, __name__)

    # 全局兜底："取消"文本在没有进行中的重置对话时给出明确反馈
    # （注册进 GLOBAL 且排在 login_manager 之前，避免被登录流程的文本处理器静默吞掉）
    register_handler(MessageHandler(filters.Text("取消"), handle_global_cancel), __name__)

    logger.info(f"✅ [{__MODULE_NAME__}] V4.0 已就绪（4命令 + 三档权限矩阵 + 全局权限网关）")


# ---- 配置热更新（保存后由 core.config_runtime 调用）----
def _refresh_from_env():
    """重算本模块的模块级常量（保存配置后由 core.config_runtime 调用）"""
    global CZ_TTL, CZ_QUIET_SEC
    CZ_TTL = int(os.getenv("ADMIN_CZ_TTL", "120"))
    CZ_QUIET_SEC = int(os.getenv("ADMIN_CZ_QUIET", "6"))

try:
    from core.config_runtime import register_refresher as _reg_cfg_rt
    _reg_cfg_rt(_refresh_from_env)
except Exception:  # pragma: no cover
    pass
