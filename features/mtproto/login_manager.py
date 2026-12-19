#openbot\features\mtproto\login_manager.py
import logging
import asyncio
import time  # [FIX-20261024-E-03] 登录状态超时清理
import traceback
from telegram import Update
from telegram.ext import ContextTypes, MessageHandler, CommandHandler, filters
from core.client_ops import READ_TIMEOUT
from core.utils import is_valid_phone, is_admin
from core.command_registry import register_handler

# 1. 初始化
logger = logging.getLogger(__name__)
user_login_states = {}
# [FIX-20261024-E-03] 登录状态超时（秒）：超过则视为放弃，自动清理
_LOGIN_STATE_TTL = 300  # 5 分钟

# 元数据定义 (用于看板显示标题)
__MODULE_NAME__ = "MTProto 登录管理器"

async def _clean_user_state(user_id: int) -> None:
    """清理内存中的登录中间状态"""
    if user_id in user_login_states:
        del user_login_states[user_id]
        logger.info(f"🧹 已从内存销毁用户 {user_id} 的登录凭据")

async def mtlogin_handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """/mtlogin 指令入口"""
    user_id = update.effective_user.id
    # 优先从函数属性获取 manager
    manager = getattr(mtlogin_handler, "manager", None)
    
    if not is_admin(user_id, manager.config):
        await update.message.reply_html("🚫 <b>权限不足</b>")
        return

    status_msg = await update.message.reply_html("🔍 <b>正在查询 MTProto 会话状态...</b>")
    client_wrapper = manager.mtproto_client

    try:
        # 检查是否已登录
        is_auth = await asyncio.wait_for(client_wrapper.is_authorized(), timeout=5.0)
        if is_auth:
            me = await client_wrapper.client.get_me()
            await status_msg.edit_text(
                f"✅ <b>MTProto 已就绪</b>\n"
                f"👤 账户：<code>{me.first_name}</code>\n"
                f"📱 手机：<code>+{me.phone}</code>",
                parse_mode="HTML"
            )
            return
    except Exception:
        pass

    # 进入状态机
    # [FIX-20261024-E-03] 状态带时间戳，超时自动清理
    user_login_states[user_id] = {"step": "wait_phone", "manager": manager, "_ts": time.time()}
    await status_msg.edit_text("🚀 <b>开始登录流程</b>\n请输入手机号 (带国家码，例如 +86138...)：", parse_mode="HTML")

async def handle_login_steps(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """处理登录步骤：自动撤回敏感消息 + 内存销毁"""
    user_id = update.effective_user.id
    if user_id not in user_login_states:
        logger.info(f"[MTLogin] handle_login_steps 被调用但无状态: user={user_id} text={update.message.text[:24] if update.message and update.message.text else ''!r}")
        return
    # [FIX-20261024-E-03] 状态超时检查：超过 5 分钟自动清理，用户需重新 /mtlogin
    state = user_login_states[user_id]
    _elapsed = time.time() - state.get("_ts", time.time())
    if _elapsed > _LOGIN_STATE_TTL:
        await _clean_user_state(user_id)
        await update.message.reply_text("⏰ 登录状态已超时（5 分钟），请重新 /mtlogin 开始。")
        return
    text = update.message.text.strip()
    # 核心修复：确保从 state 或属性稳定获取 manager
    manager = state.get("manager") or getattr(handle_login_steps, "manager", None)
    # [FIX-20261024-E-02] None 防御：mtproto_client 未就绪时不裸访问 .client
    if not manager or not manager.mtproto_client:
        await update.message.reply_html("❌ <b>MTProto 未就绪</b>\n请等待引擎启动后再试 /mtlogin。")
        user_login_states.pop(user_id, None)
        return
    client = manager.mtproto_client.client

    # 💡 【物理撤回】保护隐私
    try:
        await update.message.delete()
    except Exception as e:
        logger.warning(f"无法撤回消息: {e}")

    try:
        # 🔌 确保 MTProto 客户端已连接（带异步锁防止并发连接竞态条件）
        # 【诊断+防护】等锁/连接整体加超时，防止共享 _connect_lock 被下载监听占用时永久挂起导致"没反应"
        try:
            _conn_ok = await asyncio.wait_for(manager.mtproto_client.ensure_connected(), timeout=15)
        except asyncio.TimeoutError:
            _conn_ok = False
            logger.error("[MTLogin] ensure_connected 等锁或连接超时（>15s），可能被下载监听占用锁")
        logger.info(f"[MTLogin] ensure_connected 结果={_conn_ok}")
        if not _conn_ok:
            await update.message.reply_html("❌ <b>MTProto 连接失败/超时</b>\n请稍后重试或检查代理。")
            return

        # 步骤 1：处理手机号
        if state["step"] == "wait_phone":
            if not is_valid_phone(text):
                await update.message.reply_html("⚠️ <b>格式错误</b>，请重新输入（需带+号和国家码）：")
                return
            
            state["phone"] = text
            sent_code = await client.send_code_request(text)
            state["phone_code_hash"] = sent_code.phone_code_hash
            state["step"] = "wait_code"
            await update.message.reply_html("📩 <b>验证码已发送</b>\n(已撤回您的手机号，请在此回复验证码)：")

        # 步骤 2：处理验证码
        elif state["step"] == "wait_code":
            try:
                await client.sign_in(
                    phone=state["phone"], 
                    phone_code_hash=state["phone_code_hash"], 
                    code=text
                )
                await _login_success_feedback(update, user_id, client)
            except Exception as e:
                if "password" in str(e).lower():
                    state["step"] = "wait_password"
                    await update.message.reply_html("🔐 <b>两步验证</b>\n检测到二级密码，请输入：\n(您的验证码已撤回)")
                else: 
                    await _clean_user_state(user_id)
                    await update.message.reply_html(f"❌ <b>验证码错误</b>\n流程已中断。请重新执行 /mtlogin")

        # 步骤 3：处理二级密码（密码错误可重试，不中断流程）
        elif state["step"] == "wait_password":
            try:
                await client.sign_in(password=text)
                await _login_success_feedback(update, user_id, client)
            except Exception as e:
                err_msg = str(e).lower()
                if "password" in err_msg or "invalid" in err_msg or "hash" in err_msg:
                    # 密码错误，保持在 wait_password 状态，允许重试
                    await update.message.reply_html(
                        "❌ <b>二级密码错误</b>\n"
                        "请重新输入（不会重新发送验证码）：\n"
                        "(您的密码已撤回)"
                    )
                else:
                    # 其他错误，中断流程
                    logger.error(f"二级密码登录异常: {traceback.format_exc()}")
                    await _clean_user_state(user_id)
                    await update.message.reply_html(f"❌ <b>操作失败</b>\n原因：<code>{str(e)}</code>")

    except Exception as e:
        logger.error(f"登录失败: {traceback.format_exc()}")
        await _clean_user_state(user_id)
        await update.message.reply_html(f"❌ <b>操作失败</b>\n原因：<code>{str(e)}</code>")

async def _login_success_feedback(update: Update, user_id: int, client) -> None:
    """成功反馈 + 刷新收藏夹监听用户ID + 内存销毁"""
    # S5修复：登录成功后刷新 mt_downloader 的 SAVED_USER_ID，
    # 否则启动时未登录、登录后才 /mtlogin 的场景下，收藏夹新消息监听会一直失效
    try:
        me = await asyncio.wait_for(client.get_me(), timeout=READ_TIMEOUT)
        from core import download_engine as _engine
        _engine.SAVED_USER_ID = me.id
        logger.info(f"👤 登录成功，刷新收藏夹监听用户ID: {me.id}")
    except Exception as e:
        logger.warning(f"⚠️ 刷新收藏夹监听用户ID失败: {e}")
    # [FIX-BETA.1.98] 全新登录的会话是空壳，里面没有任何实体缓存，
    # 不预热的话 devverify / 按 id 定位群或用户都会报
    # "Could not find the input entity for PeerUser(...)"，要手动同步一次才恢复。
    # 登录成功后主动拉一次对话列表把实体缓存灌进去；放后台任务，不拖慢成功提示。
    async def _warmup_dialogs():
        try:
            _dlgs = await asyncio.wait_for(client.get_dialogs(limit=None), timeout=45)
            logger.info(f"🔥 登录后预热对话列表完成：{len(_dlgs)} 个对话（实体缓存已建立）")
        except Exception as e:
            logger.warning(f"⚠️ 登录后预热对话列表失败（不影响登录，可稍后手动同步）: {e}")

    asyncio.create_task(_warmup_dialogs())
    await update.message.reply_html(
        "✨ <b>MTProto 授权成功！</b>\n\n"
        "✅ 会话已保存至本地文件\n"
        "🧹 内存中间件已清理完毕。"
    )
    await _clean_user_state(user_id)

# ===================== 注册入口 =====================

def register(manager):
    # 1. 预挂载资源，防止 handle_login_steps 找不到 manager
    mtlogin_handler.manager = manager
    handle_login_steps.manager = manager
    
    # 2. 注册主指令
    register_handler(CommandHandler("mtlogin", mtlogin_handler), __name__)
    
    # 3. 核心修复：注册 MessageHandler 并显式绑定 __name__
    # 这样系统看板就能识别到这个监听器属于"MTProto 登录管理器"
    register_handler(
        MessageHandler(
            filters.TEXT & ~filters.COMMAND & filters.ChatType.PRIVATE, 
            handle_login_steps
        ), 
        __name__
    )
    
    logger.info(f"✅ [{__MODULE_NAME__}] V1.0 已就绪")
