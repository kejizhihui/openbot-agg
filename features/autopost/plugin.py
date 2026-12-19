#openbot/features/autopost/plugin.py
# [FIX-20261024-E-10] 文件头路径注释过时（原写 tmp_plugins/，已迁至 features/）
"""
自动投稿机器人插件（改造自 telegbot.org 源码）
流程：私聊投稿 → 审稿群审核 → 发布到频道（实名/匿名）

用法：
1. 在下方配置里填 ADMIN_ID / GROUP_ID / PUBLISH_CHANNEL_ID
2. 用户私聊机器人转发/发送内容 → bot 问"保留来源/匿名/取消"
3. 稿子自动转到审稿群 → 管理员点"采用" → 发布到频道 + 通知投稿人
"""
import logging
import json
import os
import shutil
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import ContextTypes, CommandHandler, MessageHandler, CallbackQueryHandler, filters
from core.command_registry import register_handler, set_handler_group

logger = logging.getLogger(__name__)
__MODULE_NAME__ = "自动投稿"

# ============ 配置（在这里填你的，或私聊后 /setgroup 设审稿群） ============
# [FIX-20261024-E-11] 原硬编码 ADMIN_ID=1499884751 改为 0（禁用回退），
#   实际权限由 core.permission 从 .env ADMIN_ID / web 配置 owner/admins 读取
ADMIN_ID = 0                  # 历史回退值（仅当 permission 模块不可用时使用；0=禁用回退）
GROUP_ID = 0                  # 审稿群 ID（负值，如 -1001234567890）
PUBLISH_CHANNEL_ID = ""       # 发布频道 ID（负值，如 -1001234567890）
# =========================================================================

_PLUGIN_DIR = os.path.dirname(os.path.abspath(__file__))
# [FIX-20261207] 投稿数据从 features/（镜像内路径，重建容器即丢）挪到 data/（挂载卷，持久可备份）
_LEGACY_FILE = os.path.join(_PLUGIN_DIR, "submission_data.json")  # 老位置，仅一次性迁移用
try:
    from core.database import DATA_DIR
except Exception:  # core 不可用时兜底：项目根/data
    DATA_DIR = os.path.join(os.path.dirname(os.path.dirname(_PLUGIN_DIR)), "data")
DATA_FILE = os.path.join(DATA_DIR, "submission_data.json")
submission_list = {}
_CONFIG = None  # register 时存入 manager.config，供权限校验


def _can_review(user_id: int) -> bool:
    """审稿权限：/admin 配置的 owner/admin + .env ADMIN_ID/ADMIN_LIST；无 config 时回退仅 ADMIN_ID"""
    if _CONFIG:
        try:
            from core.utils import is_admin
            return bool(is_admin(user_id, _CONFIG))
        except Exception as e:
            logger.warning("权限模块不可用，回退 ADMIN_ID: %s", e)
    return user_id == ADMIN_ID


def _load():
    global submission_list, GROUP_ID, PUBLISH_CHANNEL_ID
    # [FIX-20261207] 首次启动迁移：data/ 没有、features/ 老文件有，就复制一份（老文件保留不删）
    try:
        if not os.path.exists(DATA_FILE) and os.path.exists(_LEGACY_FILE):
            os.makedirs(DATA_DIR, exist_ok=True)
            shutil.copy2(_LEGACY_FILE, DATA_FILE)
            logger.warning("投稿数据已从 features/ 迁移到 %s", DATA_FILE)
    except Exception as e:
        logger.error(f"迁移投稿数据失败（继续按老逻辑读）: {e}")
    try:
        if os.path.exists(DATA_FILE):
            with open(DATA_FILE, "r", encoding="utf-8") as f:
                submission_list = json.load(f)
            meta = submission_list.pop("_meta", {})
            if meta.get("GROUP_ID"):
                GROUP_ID = meta["GROUP_ID"]
            if meta.get("PUBLISH_CHANNEL_ID"):
                PUBLISH_CHANNEL_ID = meta["PUBLISH_CHANNEL_ID"]
    except Exception as e:
        logger.error(f"载入投稿数据失败: {e}")
        submission_list = {}


def _save():
    store = dict(submission_list)
    store["_meta"] = {"ADMIN_ID": ADMIN_ID, "GROUP_ID": GROUP_ID,
                      "PUBLISH_CHANNEL_ID": PUBLISH_CHANNEL_ID}
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        # [FIX-20261212-R4] 原子写：投稿 JSON 写坏等于审稿状态全丢
        from core.atomic_io import atomic_write_text
        atomic_write_text(DATA_FILE, json.dumps(store, ensure_ascii=False, indent=1))
    except Exception as e:
        logger.error(f"保存投稿数据失败: {e}")
        # [FIX-20261207] data/ 写不进去时退回老位置，至少别丢审稿状态
        try:
            from core.atomic_io import atomic_write_text
            atomic_write_text(_LEGACY_FILE, json.dumps(store, ensure_ascii=False, indent=1))
            logger.warning("已退回写入 %s", _LEGACY_FILE)
        except Exception as e2:
            logger.error(f"退回写入也失败: {e2}")


async def _send_to_channel(bot, chat_id, msg):
    """匿名重发到发布频道（去掉来源）"""
    caption = getattr(msg, "caption", None)
    if msg.audio:
        return await bot.send_audio(chat_id, audio=msg.audio, caption=caption)
    if msg.document:
        return await bot.send_document(chat_id, document=msg.document, caption=caption)
    if msg.voice:
        return await bot.send_voice(chat_id, voice=msg.voice, caption=caption)
    if msg.video:
        return await bot.send_video(chat_id, video=msg.video, caption=caption)
    if msg.photo:
        return await bot.send_photo(chat_id, photo=msg.photo[0], caption=caption)
    text = msg.text or msg.caption or ""
    return await bot.send_message(chat_id, text=text)


async def on_private_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """私聊投稿入口：用户发内容给 bot → 弹来源选择按钮"""
    chat = update.effective_chat
    if chat is None or chat.type != "private":
        return
    msg = update.message
    if not msg:
        return
    if msg.text and msg.text.startswith("/"):
        return  # 命令交给命令 handler
    # 【冲突修复】MTProto 登录流程期间不拦截：
    # /mtlogin 等待手机号/验证码/二级密码时，用户输入的都是普通文本，
    # 若投稿入口抢占，会吞掉登录输入。这里检测到用户正处登录流程则让路。
    try:
        from features.mtproto.login_manager import user_login_states
        uid = update.effective_user.id if update.effective_user else None
        if uid and uid in user_login_states:
            return
    except Exception:
        pass
    buttons = [
        [InlineKeyboardButton("保留来源", callback_data="submission_type:real"),
         InlineKeyboardButton("匿名投稿", callback_data="submission_type:anonymous")],
        [InlineKeyboardButton("取消投稿", callback_data="cancel:submission")],
    ]
    await msg.reply_text("即将完成投稿...\n是否保留消息来源（保留发送者用户名）？",
                         reply_to_message_id=msg.message_id,
                         reply_markup=InlineKeyboardMarkup(buttons))


async def on_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    data = query.data or ""
    if not data.startswith(("submission_type:", "receive:", "cancel:")):
        return  # 非本插件回调，交给其它插件

    await query.answer()

    if data == "cancel:submission":
        try:
            await query.edit_message_text("已取消投稿")
        except Exception:
            pass
        return

    # ---- 私聊选择来源后：转发到审稿群，挂"采用"按钮 ----
    if data.startswith("submission_type:"):
        sub_type = data.split(":")[1]
        reply = query.message.reply_to_message
        if not reply:
            await query.edit_message_text("投稿失败：找不到原消息")
            return
        try:
            fwd = await context.bot.forward_message(GROUP_ID, query.message.chat_id, reply.message_id)
        except Exception as e:
            await query.edit_message_text(f"转发到审稿群失败：{e}")
            return
        # PTB v22.x 已移除 Message.forward_from，改用 forward_origin（跨版本兼容）
        sender = (
            getattr(reply, "forward_from", None)
            or getattr(getattr(reply, "forward_origin", None), "sender_user", None)
            or reply.from_user
        )
        sname = sender.full_name if sender else "未知"
        sid = sender.id if sender else 0
        key = f"{GROUP_ID}:{fwd.message_id}"
        submission_list[key] = {
            "posted": False, "type": sub_type,
            "Sender_Name": sname, "Sender_ID": sid,
            "Original_MsgID": reply.message_id, "Markup_ID": None,
        }
        src = "保留" if sub_type == "real" else "匿名"
        text = f"新投稿\n投稿人: [{sname}](tg://user?id={sid})\n来源: {src}"
        try:
            markup_msg = await context.bot.send_message(
                GROUP_ID, text, reply_to_message_id=fwd.message_id,
                reply_markup=InlineKeyboardMarkup(
                    [[InlineKeyboardButton("采用", callback_data=f"receive:{sub_type}")]]),
                parse_mode="Markdown")
            submission_list[key]["Markup_ID"] = markup_msg.message_id
            _save()
        except Exception as e:
            logger.error(f"审稿提示发送失败: {e}")
        try:
            await query.edit_message_text("感谢您的投稿")
        except Exception:
            pass
        return

    # ---- 审稿群点"采用"：发布到频道 + 通知投稿人 ----
    if data.startswith("receive:"):
        sub_type = data.split(":")[1]
        post_msg = query.message.reply_to_message  # 审稿群里转发的投稿
        editor = query.from_user
        if not _can_review(editor.id):
            await query.answer("❌ 只有管理员（审稿人）才能采用")
            return
        if not post_msg:
            await query.answer("找不到投稿消息")
            return
        key = f"{GROUP_ID}:{post_msg.message_id}"
        rec = submission_list.get(key)
        if not rec:
            await query.answer("投稿记录不存在")
            return
        if rec.get("posted"):
            await query.answer("该稿已处理")
            return
        try:
            if sub_type == "real":
                await context.bot.forward_message(PUBLISH_CHANNEL_ID, GROUP_ID, post_msg.message_id)
            else:
                await _send_to_channel(context.bot, PUBLISH_CHANNEL_ID, post_msg)
        except Exception as e:
            await query.answer(f"发布失败：{e}")
            logger.error(f"发布失败: {e}")
            return
        rec["posted"] = True
        _save()
        try:
            await context.bot.send_message(rec["Sender_ID"], "您的稿件已过审，感谢您的支持",
                                           reply_to_message_id=rec["Original_MsgID"])
        except Exception:
            pass
        try:
            await query.edit_message_text(
                f"新投稿\n投稿人: [{rec['Sender_Name']}](tg://user?id={rec['Sender_ID']})\n"
                f"来源: {'保留' if sub_type == 'real' else '匿名'}\n"
                f"审稿人: [{editor.full_name}](tg://user?id={editor.id})\n已采用",
                parse_mode="Markdown")
        except Exception:
            pass
        return


async def setgroup(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """在本群设置审稿群(sg)/发布频道(fs)，仅管理员（走权限矩阵 is_admin，与审稿一致）"""
    user = update.effective_user
    if not _can_review(user.id):
        await update.message.reply_text("❌ 只有管理员能用")
        return
    global GROUP_ID, PUBLISH_CHANNEL_ID
    args = context.args or []
    chat_id = update.effective_chat.id
    if not args:
        await update.message.reply_text("用法：/setgroup sg（设本群为审稿群） 或 /setgroup fs（设本群为发布频道）")
        return
    opt = args[0].lower()
    if opt == "sg":
        GROUP_ID = chat_id
        _save()
        await update.message.reply_text(f"✅ 已设置本群为审稿群（ID: {GROUP_ID}）")
    elif opt == "fs":
        PUBLISH_CHANNEL_ID = chat_id
        _save()
        await update.message.reply_text(f"✅ 已设置本群为发布频道（ID: {PUBLISH_CHANNEL_ID}）")
    else:
        await update.message.reply_text("参数错误：用 sg（审稿群）或 fs（发布频道）")


def register(manager=None):
    global _CONFIG
    _CONFIG = getattr(manager, "config", None) if manager else None
    _load()
    register_handler(CommandHandler("setgroup", setgroup), __name__)
    # 【临时禁用(2026-10-15)】投稿私聊兜底：排查账户2 MTProto 登录时"输入手机号无响应"，
    # 先去除投稿对私聊文本的监听以排除干扰（验证后按需恢复）
    # _private_msg_h = MessageHandler(filters.ChatType.PRIVATE & ~filters.COMMAND, on_private_message)
    # set_handler_group(_private_msg_h, 1)  # 低优组1：投稿兜底（PTB __slots__，走登记表）
    # register_handler(_private_msg_h, __name__)
    register_handler(CallbackQueryHandler(on_callback), __name__)
    logger.info("✅ 自动投稿插件已加载（投稿→审稿→发布）")
