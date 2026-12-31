#openbot\features\mtproto\login_manager.py
# [2026-12-29-R2] 聊天收码整段下线：登录改走网页 /mtlogin
#   为什么：Telegram 会扫描聊天消息里的登录码，一旦发现码被发进任何聊天（包括发给机器人），
#   就把这条码标记为 "previously shared by your account"，之后 sign_in 一律拒绝：
#   "The code was entered correctly, but sign in was not allowed,
#    because this code was previously shared by your account."
#   所以这里不再收手机号/验证码/二级密码，只保留：
#     1) /mtlogin 指令：已登录 → 显示当前登录状态；未登录 → 提示网页地址
#     2) 网页登录需要复用的工具函数（号码归一化、发码、掩码等）
#     3) 登录成功后的收尾（刷新收藏夹监听 ID、预热实体缓存）
import asyncio
import logging
import os
import re
import time
import traceback

from telegram import Update
from telegram.ext import ContextTypes, CommandHandler

from core.client_ops import READ_TIMEOUT
from core.utils import is_admin
from core.command_registry import register_handler

logger = logging.getLogger(__name__)

__MODULE_NAME__ = "MTProto 登录管理器"

# [2026-12-29-R2] 兼容占位：聊天收码流程已下线，登录中间状态不再存在。
# features/autopost/plugin.py 会 import 这个名字来决定是否给登录输入让路（它自己 try/except 兜着），
# 这里保留一个永远为空的字典，避免那边拿不到名字。
user_login_states = {}

# 元数据定义 (用于看板显示标题)
# [2026-12-30] 只报「本容器这一套」的地址：多账号各跑一个容器，
#   以前这里写死 7777/7788 两条，账户1 的 bot 也把账户2 的地址贴出来，看着像串号。
_WEB_PORT = (os.getenv("WEB_PORT") or "7777").strip()
_WEB_HOST = (os.getenv("WEB_HOST") or "192.168.1.212").strip()
LOGIN_PAGE_HINT = (
    "🌐 <b>未登录，请打开网页登录</b>\n"
    f"<code>http://{_WEB_HOST}:{_WEB_PORT}/mtlogin</code>（本账号 · 端口 {_WEB_PORT}）\n\n"
    "页面里可以扫码登录、也可以填验证码，还能导出/导入会话备份、退出登录换号。\n"
    "⛔ <b>不要把验证码发到这个聊天</b>：发进 Telegram 的码会被判“已共享”，"
    "即使码是对的也会拒绝签入。"
)

# [FIX-20261229-B] 手机号归一化：is_valid_phone 太宽松（只要 + 和 1~15 位数字），
# "+18687800000" 这种把 11 位中国号写成 +1 开头的输入也能通过，码会发到别的国家号段。
_CN_MOBILE = re.compile(r"^1[3-9]\d{9}$")


def _err_line(e: Exception) -> str:
    """统一的异常描述，方便排障"""
    return f"{type(e).__name__}: {str(e).split('(caused by')[0].strip()}"


def _akfp(client) -> str:
    """auth key 指纹：用来判定“发码”和“签入”是否同一个密钥。
    Telegram 的 phone_code_hash 绑定 auth key，换 key 必然 PHONE_CODE_EXPIRED。"""
    try:
        return client.session.auth_key.key[:6].hex()
    except Exception:
        return "?"


def _normalize_phone(raw: str):
    """返回 (规范化号码 或 None, 提示类型)
    提示类型: None=正常 / 'suspect'=11位1开头疑似漏了86，需用户确认 / 'bad'=格式不合法"""
    t = (raw or "").replace(" ", "").replace("-", "").strip()
    if not t:
        return None, "bad"
    if not t.startswith("+"):
        t = "+" + t                       # 用户省了 + 号
    digits = t.lstrip("+")
    if not digits.isdigit() or not (7 <= len(digits) <= 15):
        return None, "bad"
    if digits.startswith("86") and len(digits) == 13:
        return "+" + digits, None         # 标准中国号
    if _CN_MOBILE.match(digits):
        if t.startswith("+1") and len(digits) == 11:
            return None, "suspect"        # 到底是 +1 还是漏了 86？必须让用户确认
        return "+86" + digits, None
    return t, None


def _mask_phone(p: str) -> str:
    """掩码显示，便于用户核对号码是否写对"""
    d = (p or "").lstrip("+")
    if len(d) <= 6:
        return "+" + d[:2] + "*" * max(0, len(d) - 2)
    return "+" + d[:4] + "*" * (len(d) - 7) + d[-3:]


_CODE_TYPE_TEXT = {
    "SentCodeTypeSms": "手机短信（去短信里找那条 6 位码）",
    "SentCodeTypeApp": "Telegram 应用内提示（打开 Telegram，看「Telegram」服务号里最新一条 Login code）",
    "SentCodeTypeCall": "电话播报（接听后按语音输入）",
    "SentCodeTypeFlashCall": "闪断来电（按来电号码末位输入）",
    "SentCodeTypeMissedCall": "未接来电（按末位输入）",
    "SentCodeTypeEmailCode": "邮箱验证码",
    "SentCodeTypeFragmentSms": "Fragment 短信",
}


def _code_type_name(sent_code) -> str:
    return _CODE_TYPE_TEXT.get(type(sent_code.type).__name__, type(sent_code.type).__name__)


async def _send_code(client, phone: str):
    """发码：优先强推短信（SMS 码不会和 Telegram 应用里那堆历史码混在一起），
    强推失败再退回默认投递。返回 SentCode。"""
    try:
        sc = await client.send_code_request(phone, force_sms=True)
        if type(sc.type).__name__ == "SentCodeTypeSms":
            logger.info(f"[MTLogin] 已强推短信发码 ak={_akfp(client)}")
        else:
            logger.info(f"[MTLogin] 强推短信被服务端降级为 {type(sc.type).__name__}（该号可能不允许短信发码）")
        return sc
    except Exception as e:
        logger.warning(f"[MTLogin] 强推短信失败，退回默认投递: {_err_line(e)}")
        return await client.send_code_request(phone)


async def post_login_hook(manager, client) -> None:
    """登录成功后的收尾：网页登录和导入会话都调它。
    S5修复：刷新 mt_downloader 的 SAVED_USER_ID，否则启动时未登录、登录后才登录的场景下，
    收藏夹新消息监听会一直失效。"""
    try:
        me = await asyncio.wait_for(client.get_me(), timeout=READ_TIMEOUT)
        from core import download_engine as _engine
        _engine.SAVED_USER_ID = me.id
        logger.info(f"👤 登录成功，刷新收藏夹监听用户ID: {me.id}")
    except Exception as e:
        logger.warning(f"⚠️ 刷新收藏夹监听用户ID失败: {e}")

    # [FIX-BETA.1.98] 全新登录的会话是空壳，里面没有任何实体缓存，不预热的话
    # devverify / 按 id 定位群或用户都会报 "Could not find the input entity"。
    async def _warmup_dialogs():
        try:
            _dlgs = await asyncio.wait_for(client.get_dialogs(limit=None), timeout=45)
            logger.info(f"🔥 登录后预热对话列表完成：{len(_dlgs)} 个对话（实体缓存已建立）")
        except Exception as e:
            logger.warning(f"⚠️ 登录后预热对话列表失败（不影响登录，可稍后手动同步）: {e}")

    try:
        asyncio.create_task(_warmup_dialogs())
    except Exception:
        pass


async def mtlogin_handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """/mtlogin 指令入口：已登录显示状态，未登录只给网页地址（聊天里不收码）"""
    user_id = update.effective_user.id
    manager = getattr(mtlogin_handler, "manager", None)
    if manager is None:
        from core.context import get_manager
        manager = get_manager()

    if not is_admin(user_id, manager.config if manager else None):
        await update.message.reply_html("🚫 <b>权限不足</b>")
        return

    cw = getattr(manager, "mtproto_client", None) if manager else None
    if not cw:
        await update.message.reply_html("❌ <b>MTProto 未就绪</b>\n请等引擎启动后再试 /mtlogin。")
        return

    # 已登录 → 直接显示当前登录状态（与登录成功后的反馈一致）
    try:
        is_auth = await asyncio.wait_for(cw.is_authorized(), timeout=8.0)
    except Exception:
        is_auth = False
    if is_auth:
        try:
            me = await asyncio.wait_for(cw.client.get_me(), timeout=READ_TIMEOUT)
            uname = f" · @{me.username}" if getattr(me, "username", None) else ""
            await update.message.reply_html(
                "✅ <b>MTProto 已就绪（已登录）</b>\n"
                f"👤 账户：<code>{me.first_name or ''}</code>{uname}\n"
                f"🆔 ID：<code>{me.id}</code>\n"
                f"📱 手机：<code>+{me.phone}</code>\n\n"
                "要换号或导出会话，打开网页：<code>http://192.168.1.212:7777/mtlogin</code>"
            )
        except Exception as e:
            logger.warning(f"[MTLogin] 读取登录信息失败: {_err_line(e)}")
            await update.message.reply_html("✅ <b>MTProto 已就绪（已登录）</b>\n（读取账户信息失败，可打开网页查看）")
        return

    # 未登录 → 只给网页地址
    await update.message.reply_html(LOGIN_PAGE_HINT)


# ===================== 注册入口 =====================

def register(manager):
    mtlogin_handler.manager = manager

    # [2026-12-29] 网页登录：扫码 / 验证码 / 会话备份 全在网页里，码不经过 Telegram 消息通道
    if getattr(manager, "web_app", None):
        try:
            from .web_login import register_routes
            register_routes(manager.web_app)
            logger.info("✅ [MTProto 登录] 网页登录页已挂载：/mtlogin")
        except Exception as e:
            logger.warning(f"⚠️ 网页登录路由注册失败: {e}")

    register_handler(CommandHandler("mtlogin", mtlogin_handler), __name__)

    logger.info(f"✅ [{__MODULE_NAME__}] V1.1 已就绪（网页登录 + 状态查询）")
