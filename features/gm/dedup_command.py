#openbot\features\gm\dedup_command.py
"""
/dedup 群内查重清理：按文件指纹（文件ID）去重，删除最旧重复、保留最新一份
- 走 MTProto（telethon）线，可删任意成员消息（含他人发的）
- 只处理带媒体的消息（photo/document 有文件ID）；纯文本 / 网页预览（WebPage）忽略
- 流程：全量扫描 → 同指纹分组 → 每组保留最新、其余标记待删 → 分批删除 + 批间随机休息防风控
- 中断可安全重跑（已删消息不再出现，幂等，不重复删、不误删保留项）
- 大量删消息有 Telegram 风控风险，删除节奏刻意保守（每批 30 条 + 批间 10~20 秒）
权限：仅管理员
"""
import asyncio
import logging
import random
# [FIX-20261024-D-18] 改顶部 import re（原 __import__("re") 连写两次）
import re

from telegram import Update
from telegram.ext import CommandHandler, ContextTypes
from telethon import types

from core.command_registry import register_handler
from core.utils import is_admin
from core.client_ops import get_messages as _get_messages
from core.client_ops import get_entity as _get_entity
from core.client_ops import delete_messages as _delete_messages

logger = logging.getLogger(__name__)
__MODULE_NAME__ = "群内查重清理 /dedup"

# 全局任务锁：同一时刻只跑一个查重任务，避免 MTProto 连接/闸门争抢
_dedup_lock = asyncio.Lock()

# 防风控参数（保守）
_SCAN_BATCH = 200      # 扫描每批拉取条数
_DEL_BATCH = 30        # 每批删除条数
_DEL_REST_MIN = 10     # 批间休息下限（秒）
_DEL_REST_MAX = 20     # 批间休息上限（秒）

_TME_RE = re.compile(
    r'(?:https?://)?(?:www\.)?t(?:elegram)?\.me/(?:c/)?([^/\s?]+)',
    re.IGNORECASE,
)


def _media_key(msg):
    """提取文件指纹；无文件（纯文本/网页预览）返回 None"""
    m = getattr(msg, "media", None)
    if not m or isinstance(m, types.MessageMediaWebPage):
        return None
    if isinstance(m, types.MessageMediaPhoto):
        # 同一张照片用 photo.id 作为指纹
        return ("photo", m.photo.id)
    if isinstance(m, types.MessageMediaDocument):
        # 同一文件/视频/贴纸/语音用 document.id 作为指纹
        return ("doc", m.document.id)
    return None


async def _scan_all(client, entity, progress=None):
    """全量扫描群历史，返回 (groups, total, skipped)
    groups: dict[指纹] = [(msg_id, date), ...]（date 可能为 None）"""
    groups = {}
    total = 0
    skipped = 0
    cursor = 0  # offset_id：0 表示从最新一批开始，逐批向更旧翻
    while True:
        msgs = await _get_messages(client, entity, limit=_SCAN_BATCH, offset_id=cursor)
        if not msgs:
            break
        for m in msgs:
            total += 1
            key = _media_key(m)
            if key is None:
                skipped += 1
                continue
            groups.setdefault(key, []).append((m.id, getattr(m, "date", None)))
        cursor = min(m.id for m in msgs)
        if progress:
            await progress(f"扫描中：已遍历 {total} 条消息，{len(groups)} 个文件指纹...")
        if len(msgs) < _SCAN_BATCH:
            break
    return groups, total, skipped


def _build_del_list(groups):
    """每组保留最新一条，其余返回待删 msg_id 列表"""
    del_ids = []
    kept = 0
    for key, items in groups.items():
        if len(items) <= 1:
            continue
        # 最新（date 大 / id 大）在前；保留第 0 条（最新），删 items[1:] 的 msg_id
        items.sort(key=lambda x: (x[1] is not None, x[1], x[0]), reverse=True)
        for mid, _dt in items[1:]:
            del_ids.append(mid)
        kept += 1
    return del_ids, kept


async def handle_dedup(update: Update, context: ContextTypes.DEFAULT_TYPE):
    manager = context.bot_data.get("manager")
    if not manager or not is_admin(update.effective_user.id, manager.config):
        await update.effective_message.reply_text("⛔ 仅管理员可用")
        return

    text = (update.effective_message.text or "").strip()
    parts = text.split(maxsplit=1)
    if len(parts) < 2:
        await update.effective_message.reply_text(
            "🧹 <b>用法:</b> <code>/dedup 群ID或t.me链接</code>\n"
            "例: /dedup -1001234567890\n"
            "例: /dedup https://t.me/群用户名\n"
            "功能: 按文件ID去重，删除该群最旧的重复消息、保留最新一份（含他人发的），"
            "只处理带文件的消息，批量+休息防风控",
            parse_mode="HTML",
        )
        return

    raw = parts[1].strip()
    m = _TME_RE.search(raw)
    if not m and not raw.lstrip("-").isdigit():
        await update.effective_message.reply_text("❌ 参数应为数字群ID或 t.me 链接")
        return
    target = m.group(1) if m else raw

    client = manager.mtproto_client.client if getattr(manager, "mtproto_client", None) else None
    if not client:
        await update.effective_message.reply_text("⚠️ MTProto 未就绪，请先 /mtlogin")
        return

    status = await update.effective_message.reply_text("🧹 正在解析群...")
    logger.info("🚀 /dedup 开始: %s", target)

    async def _bg():
        try:
            entity = await _get_entity(client, int(target) if target.lstrip("-").isdigit() else target)

            async def _prog(txt):
                try:
                    await status.edit_text(txt)
                except Exception:
                    pass

            await _prog("🧹 扫描中（全量遍历，条数多需几分钟）...")
            groups, total, skipped = await _scan_all(client, entity, progress=_prog)
            del_ids, kept = _build_del_list(groups)
            dup_total = len(del_ids)

            if not dup_total:
                await _prog(f"✅ 无重复：共遍历 {total} 条消息（含媒体 {total - skipped} 条，"
                            f"{kept} 个文件指纹），没有发现文件ID重复，无需删除")
                return

            await _prog(f"🔎 发现 {dup_total} 条重复（保留最新 {kept} 条）\n"
                        f"开始分批删除（每批 {_DEL_BATCH} 条 + 休息 {_DEL_REST_MIN}~{_DEL_REST_MAX} 秒）...")

            done = 0
            for i in range(0, dup_total, _DEL_BATCH):
                batch = del_ids[i:i + _DEL_BATCH]
                try:
                    await _delete_messages(client, entity, batch)
                except Exception as e:
                    logger.error("❌ /dedup 删除批次 %s 失败: %s", i // _DEL_BATCH + 1, e)
                    await _prog(f"⚠️ 删除批次出错：{e}\n已删 {done}/{dup_total}，可重新发送 /dedup 续删（幂等）")
                    return
                done = min(i + _DEL_BATCH, dup_total)
                await _prog(f"🧹 删除中：{done}/{dup_total} 条重复消息...")
                if done < dup_total:
                    await asyncio.sleep(random.uniform(_DEL_REST_MIN, _DEL_REST_MAX))

            await _prog(
                f"✅ 查重清理完成：\n"
                f"· 遍历 {total} 条消息（含媒体 {total - skipped} 条，{kept} 个文件指纹）\n"
                f"· 删除重复 {dup_total} 条，保留最新各 1 份"
            )
            logger.info("✅ /dedup 完成: %s，删除 %d 条重复（保留 %d 份）", target, dup_total, kept)
        except Exception as e:
            logger.error(f"❌ /dedup 后台任务出错: {e}")
            try:
                await status.edit_text(f"❌ 处理失败: {e}")
            except Exception:
                pass

    async def _locked():
        async with _dedup_lock:
            await _bg()

    from core.utils import create_task_safe
    create_task_safe(_locked())


def register_dedup(manager):
    """[FIX-20261201-I-01] 入口函数改名，不再叫 register。

    原因：core/plugin_scanner 会把 features/ 下**所有顶层定义 register() 的模块**当插件
    自动 import 并调一次 register(manager)；gm_manager.register 里又显式调了一次
    → /dedup 被挂两个 CommandHandler（register_handler 按对象身份去重，两次是不同对象，
    两个都进队列），日志里「已注册」也打两次，命令双触发。

    本模块是工具模块（无独立插件入口），改名后扫描器直接跳过，只由 gm_manager 显式调用。
    """
    register_handler(CommandHandler("dedup", handle_dedup), __name__)
    logger.info("✅ [%s] 已注册", __MODULE_NAME__)
