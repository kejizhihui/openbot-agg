#openbot\features\basic\basic_manager.py
import time
import logging
import html
import asyncio
import traceback
import re
from telegram import Update
from telegram.ext import ContextTypes, CommandHandler
from core.command_registry import register_handler
from core.utils import is_admin
from core.client_ops import READ_TIMEOUT

logger = logging.getLogger(__name__)

# 💡 必须定义，用于扫描器表格左侧显示
__MODULE_NAME__ = "基础命令"

# ===================== 1. 业务处理器 =====================

async def handle_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/start - 入口欢迎"""
    user_name = update.effective_user.full_name or "用户"
    text = (
        f"👋 欢迎 {user_name}！\n"
        "我是 open_bot（kejizhihui），一个全能插件式 Telegram 机器人，可以帮你：\n\n"
        "📥 下载：群文件/视频/图片/相册，支持断点续传、跳过重复\n"
        "🔁 转发：文件一键转发到目标群，支持自动推广、条件筛选、定时任务\n"
        "🤖 AI助手：接入多模型，自主学习记忆，智能问答\n"
        "👥 群管理：进群审核、成员管理、禁言/解封、群信息查询\n"
        "🧩 插件：热加载/卸载自定义插件，能力随时扩展\n"
        "🗂 任务：下载/转发任务后台管理，进度可查、失败自动重试\n"
        "📡 自动推送：订阅内容自动分发到群\n"
        "🌐 公网穿透：Web 面板远程管理（/clweb）\n\n"
        "📂 项目地址：https://github.com/kejizhihui/openbot-agg\n"
        "📣 更新与交流：https://t.me/openbot_agg\n\n"
        "发送 /help 查看全部命令。"
    )
    await update.effective_message.reply_text(text)
    # 赞助支持：发送收款码图片（公网 URL，中文路径做百分号编码）
    try:
        from urllib.parse import quote
        sponsor_url = "https://raw.githubusercontent.com/kejizhihui/img-bed/main/img/" + quote("收.jpg")
        await update.effective_message.reply_photo(photo=sponsor_url, caption="☕ 赞助支持（收款码）")
    except Exception as e:
        logger.error(f"发送赞助图失败: {type(e).__name__}: {e}")

async def handle_ping(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/ping - 响应测试"""
    try:
        logger.info(f"🏓 PING handler 已执行: chat_id={getattr(update.effective_chat, 'id', None)} type={getattr(update.effective_chat, 'type', None)} user={getattr(update.effective_user, 'id', None)}")
    except Exception:
        pass
    start_time = time.time()
    try:
        sent = await update.effective_message.reply_text("🏓 Pong!")
        ms = (time.time() - start_time) * 1000
        await sent.edit_text(f"🏓 Pong!\n响应时间：{ms:.2f} ms")
    except Exception as e:
        logger.error(f"Ping 回复失败: {type(e).__name__}: {e}")

# [2026-12-14] /ceshi 已删除：只回"✅ 正常"、不测耗时，功能被 /ping（往返+毫秒数）完全覆盖

async def handle_id(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/id [链接/ID/空] - 智能身份与实体解析器 (整合原插件1/2所有字段)"""
    manager = getattr(handle_id, "manager", None) or context.bot_data.get('manager')
    msg = update.effective_message
    user = update.effective_user
    chat = update.effective_chat
    
    # --- 场景 A: 无参数 - 完整复刻原 idd 逻辑 (包含语言和类型) ---
    if not context.args:
        # 昵称/标题等用户可控文本必须 HTML 转义，否则含 < > & 会解析报错或破坏格式
        safe_name = html.escape(user.full_name or "用户")
        report = (
            f"🆔 <b>详细 ID 信息报告</b>\n"
            f"━━━━━━━━━━━━━━━\n"
            f"👤 <b>用户信息:</b>\n"
            f"• 姓名: <code>{safe_name}</code>\n"
            f"• UID: <code>{user.id}</code>\n"
            f"• 语言: <code>{html.escape(user.language_code or '未知')}</code>\n\n"
            f"📢 <b>聊天信息:</b>\n"
            f"• 标题: <code>{html.escape(chat.title or '私聊')}</code>\n"
            f"• CID: <code>{chat.id}</code>\n"
            f"• 类型: <code>{html.escape(chat.type)}</code>\n\n"
            f"💡 <i>提示：输入 /id [链接/ID] 可进行跨频道探测</i>"
        )
        return await msg.reply_text(report, parse_mode="HTML")

    # --- 场景 B: 有参数 - 跨频道深度探测 (MTProto 逻辑) ---
    target = context.args[0].strip()
    if not manager or not manager.mtproto_client:
        return await msg.reply_text("❌ MTProto 客户端未就绪，无法进行深度解析")

    wait_msg = await msg.reply_text("🔍 正在检索远程实体信息...")
    
    try:
        client = manager.mtproto_client.client
        if not await manager.mtproto_client.ensure_ready():
            await wait_msg.edit_text("❌ <b>MTProto 未就绪</b>\n未登录或连接失败，请先 /mtlogin。", parse_mode="HTML")
            return

        # 智能识别数字 ID (含负号) 或 字符串链接
        search_param = int(target) if re.match(r'^-?\d+$', target) else target
        
        # MTProto 核心探测
        entity = await asyncio.wait_for(client.get_entity(search_param), timeout=READ_TIMEOUT)
        
        # 属性提取与 ID 救助
        raw_id = entity.id
        # 针对频道/超级群组补全 -100 前缀，确保可直接用于下载指令
        is_chan = hasattr(entity, 'broadcast') or hasattr(entity, 'megagroup')
        final_id = f"-100{raw_id}" if is_chan and not str(raw_id).startswith("-100") else str(raw_id)
        
        title = getattr(entity, 'title', None) or f"{getattr(entity, 'first_name', '')} {getattr(entity, 'last_name', '')}".strip()
        username = f"@{entity.username}" if getattr(entity, 'username', None) else "无"
        f_auth = "❌ 禁转/限存" if getattr(entity, 'noforwards', False) else "✅ 允许转发"
        dc_id = getattr(entity.photo, 'dc_id', '未知') if hasattr(entity, 'photo') and entity.photo else 'N/A'

        res_text = (
            f"💎 <b>远程实体解析结果</b>\n"
            f"━━━━━━━━━━━━━━━\n"
            f"• 标题: <b>{html.escape(title)}</b>\n"
            f"• 🆔 ID: <code>{final_id}</code>\n"
            f"• 用户名: {html.escape(username)}\n"
            f"• 转发: {f_auth}\n"
            f"• 分区: <code>DC {dc_id}</code>\n\n"
            f"💡 <i>提示：点击 ID 即可自动复制</i>"
        )
        await wait_msg.edit_text(res_text, parse_mode="HTML")

    except Exception as e:
        logger.error(f"ID 解析失败: {traceback.format_exc()}")
        await wait_msg.edit_text(f"❌ <b>解析失败</b>\n原因: <code>{str(e)}</code>", parse_mode="HTML")

# ===================== 2. 统一注册入口 =====================

def register(manager):
    """终极 V2.7.2 零删减版"""
    for h in [handle_start, handle_ping, handle_id]:
        setattr(h, "manager", manager)

    register_handler(CommandHandler("start", handle_start), __name__)
    register_handler(CommandHandler("ping", handle_ping), __name__)
    register_handler(CommandHandler("id", handle_id), __name__)

    logger.info(f"✅ [{__MODULE_NAME__}] V1.0 全功能版基础命令已就绪")