#openbot\features\downloader\at_downloader.py
"""
转发自动下载引擎 V3.0
- 调用统一下载引擎（mt_downloader）的接口
- 所有任务存入统一数据库，支持 /dls 查看、暂停、继续、取消
- 3秒批次判定：连续转发的消息归为同一任务
"""
import logging
import os
import asyncio
import time
import html
from telethon import events, types
from core.utils import is_admin
from core.client_ops import READ_TIMEOUT
from core.download_engine import (
    create_auto_job, add_auto_task, run_auto_job,
)
from core.database import format_size, _extract_media_id, is_media_downloaded

logger = logging.getLogger(__name__)

__MODULE_NAME__ = "转发自动下载引擎"

# [FIX-20261024-C-18] 已删除死常量 BASE_DIR（0 使用）

# 用户批次会话：user_id -> {"jid": int, "last_msg_time": float, "count": int}
# 【S3热重载保护】reload 时保留，避免进行中的转发批次会话丢失
if "USER_BATCH_SESSIONS" not in globals():
    USER_BATCH_SESSIONS = {}

# Bot 的 ID（用于判断消息是否发送给 bot）
# 【S3热重载保护】reload 时保留，避免重复获取
if "BOT_ID" not in globals():
    BOT_ID = None

# ===================== 转发自动下载配置（.env 可调，默认值与历史行为一致） =====================
# 批次窗口（秒）：连续转发的消息在这个窗口内归为同一任务
DL_FORWARD_BATCH_SEC = float(os.getenv("DL_FORWARD_BATCH_SEC", "3.0"))
# 延迟启动下载（秒）：批次窗口 + 缓冲，保证同批消息都登记完再开下
DL_FORWARD_START_DELAY = float(os.getenv("DL_FORWARD_START_DELAY", "4.0"))

# ===================== MTProto 下载逻辑（调用统一引擎） =====================
async def _notify_new_job(manager, event, user_id, jid):
    """新批次任务创建后：解析来源信息并通知用户（供新批次/复用已完成任务的新批次复用）"""
    msg = event.message
    source_name = "未知"
    source_id = "未知"
    source_link = "未知"
    file_name = "未知"
    file_size = 0
    if msg.forward:
        if msg.forward.chat:
            source_id = str(msg.forward.chat_id)
            source_name = getattr(msg.forward.chat, 'title', '未知频道')
            username = getattr(msg.forward.chat, 'username', None)
            if username:
                source_link = f"https://t.me/{username}"
            else:
                raw_id = source_id.replace('-100', '') if source_id.startswith('-100') else source_id
                source_link = f"https://t.me/c/{raw_id}"
        elif msg.forward.sender:
            source_id = str(msg.forward.sender_id)
            source_name = getattr(msg.forward.sender, 'first_name', '未知用户')
            username = getattr(msg.forward.sender, 'username', None)
            source_link = f"https://t.me/{username}" if username else "私聊"
    msg_id_in_chat = "未知"
    if msg.forward and hasattr(msg.forward, 'channel_post') and msg.forward.channel_post:
        msg_id_in_chat = str(msg.forward.channel_post)
    if isinstance(msg.media, types.MessageMediaDocument):
        doc = msg.media.document
        file_size = doc.size or 0
        for a in doc.attributes:
            if isinstance(a, types.DocumentAttributeFilename):
                file_name = a.file_name
    elif isinstance(msg.media, types.MessageMediaPhoto):
        file_name = f"photo_{msg.id}.jpg"
    try:
        await manager.bot_app.bot.send_message(
            user_id,
            f"📥 <b>自动下载任务已创建</b>\n"
            f"━━━━━━━━━━━━━━━\n"
            f"📋 任务编号: <code>#{jid}</code>\n"
            f"📁 来源群: <b>{html.escape(source_name)}</b>\n"
            f"🆔 群ID: <code>{html.escape(source_id)}</code>\n"
            f"🔗 群链接: {html.escape(source_link)}\n"
            f"📨 群消息ID: <code>{html.escape(msg_id_in_chat)}</code>\n"
            f"📄 文件名: {html.escape(file_name[:50])}\n"
            f"📦 文件大小: {format_size(file_size)}\n"
            f"━━━━━━━━━━━━━━━\n"
            f"💡 3秒内连续转发的消息归为同一任务\n"
            f"用 /dls #{jid} 查看详情和下载速度",
            parse_mode="HTML"
        )
    except Exception as e:
        logger.debug(f"忽略: {e}")


async def _schedule_delayed_start(manager, jid):
    """延迟启动下载（等3秒批次结束）。
    ★ M2修复：ensure_ready 失败时重试几次，仍失败则任务留在 DB（pending），
      由启动/网络巡检续跑拉起，不再静默丢任务。"""
    async def _delayed_start():
        try:
            await asyncio.sleep(DL_FORWARD_START_DELAY)  # 等批次窗口 + 缓冲
            # M2：MTProto 未就绪时重试（最多3次，间隔2秒），避免启动瞬间未就绪丢任务
            ready = False
            for _ in range(3):
                if await manager.mtproto_client.ensure_ready():
                    ready = True
                    break
                await asyncio.sleep(2)
            if not ready:
                # 仍未就绪：任务已登记在 DB（pending），由启动/网络巡检续跑拉起，不丢任务
                logger.warning(f"⚠️ 任务 #{jid} MTProto 未就绪，延迟启动跳过（将由自动续跑拉起）")
                return
            await run_auto_job(manager, jid)
        except Exception as e:
            # ★ 防裸崩：延迟启动异常回收（run_auto_job 已兜底，此处兜 ensure_ready）
            logger.warning(f"⚠️ 延迟启动任务 #{jid} 异常: {e}")
    from core.utils import create_task_safe
    create_task_safe(_delayed_start())


async def mtproto_download_logic(client, message, jid):
    """下载单条消息，通过统一引擎的数据库记录"""
    msg_id = message.id
    chat_id = message.chat_id
    
    # 解析来源信息
    source_id = "Unknown"
    chat_name = "Direct_Transfer"
    file_name = f"{msg_id}"
    file_size = 0
    
    if message.forward:
        if message.forward.chat:
            source_id = str(message.forward.chat_id)
            # chat_id 保持 message.chat_id（bot 私聊 ID），存储逻辑不变；
            # 群名 chat_name 记转发来源群 title，来源类型由 jobs.source 记录（"转发自动下载"）
            chat_name = getattr(message.forward.chat, 'title', 'Channel')
        elif message.forward.sender:
            source_id = str(message.forward.sender_id)
            chat_name = f"User_{source_id}"
    else:
        source_id = str(message.chat_id)
        try:
            ent = await asyncio.wait_for(client.get_entity(message.chat_id), timeout=READ_TIMEOUT)
            chat_name = getattr(ent, 'title', getattr(ent, 'first_name', 'Private'))
        except Exception as e: logger.debug(f"忽略: {e}")
    
    # 提取文件名和大小
    if isinstance(message.media, types.MessageMediaDocument):
        file_size = message.media.document.size or 0
        for a in message.media.document.attributes:
            if isinstance(a, types.DocumentAttributeFilename):
                file_name = a.file_name
    elif isinstance(message.media, types.MessageMediaPhoto):
        file_name = f"photo_{msg_id}.jpg"
    
    # 添加到统一数据库（创建时即写入媒体ID；source_id=转发来源群/用户ID）
    add_auto_task(jid, msg_id, chat_id, chat_name, file_name, file_size, _extract_media_id(message.media), source_id)

# ===================== MTProto 底层监听 (批次判定) =====================
# [FIX-20261214-DL7] 回调不能只靠"函数属性 .manager"取 manager：
#   热重载会换掉函数对象、启动期 register 还没跑到，都会让 .manager 不存在 →
#   每秒一条 AttributeError 且用户那条消息被静默丢掉。改成模块级 _MANAGER + 短暂等待。
_MANAGER = None


def _get_manager():
    return _MANAGER or getattr(mt_on_new_message, "manager", None)


async def mt_on_new_message(event):
    global BOT_ID
    # 只处理发送给 bot 的私聊消息（排除收藏夹和其他私聊）
    if not event.is_private: return
    
    # 延迟获取 BOT_ID（register 时 Bot 可能还没初始化完）
    if not BOT_ID:
        try:
            manager = _get_manager()
            if manager is None:
                raise AttributeError("manager 未注入")
            BOT_ID = manager.bot_app.bot.id
            logger.info(f"🤖 Bot ID: {BOT_ID}，只监听发送给 bot 的私聊消息")
        except Exception as e:
            logger.warning(f"⚠️ 获取 Bot ID 失败: {e}，跳过本条消息")
            return
    
    if event.chat_id != BOT_ID: return
    manager = _get_manager()
    if manager is None:
        # [FIX-20261214-DL7] 启动扫描还没走到 register：等最多 3 秒，别把这条消息静默丢掉
        for _ in range(3):
            await asyncio.sleep(1)
            manager = _get_manager()
            if manager is not None:
                break
        if manager is None:
            logger.warning("⚠️ 插件尚未注册完成（manager 未注入），本条消息未处理")
            return
    if not is_admin(event.sender_id, manager.config): return
    if not event.message.media: return
    
    # 只处理真正的文档和图片，过滤掉链接预览(MessageMediaWebPage)、投票、位置等不可下载媒体
    if not isinstance(event.message.media, (types.MessageMediaDocument, types.MessageMediaPhoto)):
        return

    # 🚨 全局去重：该媒体（document.id/photo.id）已下载/下载中 → 跳过（不创建任务），
    #   但回复用户告知已跳过（否则用户以为没反应）
    _media_id = _extract_media_id(event.message.media)
    if _media_id and is_media_downloaded(_media_id):
        logger.info(f"⏭️ 转发自动下载去重跳过: media_id={_media_id}")
        try:
            await manager.bot_app.bot.send_message(
                event.sender_id,
                "⏭️ 该文件已下载过（全局去重），已跳过重复下载"
            )
        except Exception as e:
            logger.warning(f"📨 去重跳过通知发送失败: {e}")
        return

    user_id = event.sender_id
    now = time.time()
    
    # 3 秒批次判定逻辑
    session = USER_BATCH_SESSIONS.get(user_id)
    if session and (now - session["last_msg_time"] < DL_FORWARD_BATCH_SEC):
        # ★ M1修复：同批次但任务已完成 → 不复用已完成 jid（否则该文件静默不下载），视为新批次
        from core.database import get_job, JOB_DONE
        _j = get_job(session["jid"])
        if _j and _j["status"] == JOB_DONE:
            jid = create_auto_job(user_id, "转发自动下载")
            USER_BATCH_SESSIONS[user_id] = {"jid": jid, "last_msg_time": now, "count": 1}
            await _notify_new_job(manager, event, user_id, jid)
            await _schedule_delayed_start(manager, jid)
        else:
            # 同批次，复用 jid
            jid = session["jid"]
            session["last_msg_time"] = now
            session["count"] += 1
    else:
        # 新批次，创建新任务（通知 + 延迟启动已封装进辅助函数）
        jid = create_auto_job(user_id, "转发自动下载")
        USER_BATCH_SESSIONS[user_id] = {"jid": jid, "last_msg_time": now, "count": 1}
        await _notify_new_job(manager, event, user_id, jid)
        await _schedule_delayed_start(manager, jid)
    
    # 添加文件记录到数据库
    await mtproto_download_logic(event.client, event.message, jid)

# ===================== 状态指令（原 /at 已并入 /dls） =====================

# ===================== 注册入口 (优雅降级) =====================
def register(manager):
    global _MANAGER
    # BOT_ID 延迟到收到第一条消息时获取（register 时 Bot 可能还没初始化完）

    # MTProto 事件监听需要客户端就绪
    if not manager.mtproto_client or not manager.mtproto_client.client:
        logger.warning(f"⚠️ [{__MODULE_NAME__}] MTProto 未就绪，自动下载监听暂不可用")
        return

    try:
        client = manager.mtproto_client.client
        _MANAGER = manager
        mt_on_new_message.manager = manager
        
        # 物理防重
        client.remove_event_handler(mt_on_new_message)
        client.add_event_handler(mt_on_new_message, events.NewMessage)
        
        logger.info(f"✅ [{__MODULE_NAME__}] 已就绪（调用统一下载引擎）")
        
    except Exception as e:
        logger.error(f"❌ [{__MODULE_NAME__}] 事件监听注册失败: {e}")
