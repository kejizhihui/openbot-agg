#openbot\features\gfiles\sc_command.py
"""
/sc 收藏转发命令（归入推广转发插件，复用 promote_engine 能力）
- 解析 t.me 消息链接（公开频道/群 + 私有 c/ 数字ID）
- 取消息（相册按 grouped_id 整组拉取：两段式 ±50 → ±300，只碰相册附近）
- 提取 #标签（复用 promote_engine._extract_tags，丢弃原文字）
- 下载到临时目录 → 重传到收藏夹（Saved Messages / me）
  · 先下载再上传 = 绕开受保护频道（禁止转发）的引用式限制
  · 不带转发标记，任何保护级别都能转
- 所有 MTProto 调用带超时 + 逐步日志，卡住可定位
权限：仅管理员
"""
import asyncio
import logging

# 全局sc任务锁，保证一次只跑一个，避免MTProto连接冲突
_sc_lock = asyncio.Lock()
import re
import shutil
import tempfile

from telegram import Update
from telegram.ext import CommandHandler, ContextTypes
from telethon import types

from core.command_registry import register_handler
from core.utils import is_admin
from core.download_runner import normalize_target
from features.gfiles import promote_engine
from core.client_ops import get_messages as _get_messages
from core.client_ops import get_entity as _get_entity
from core.client_ops import send_file as _send_file

logger = logging.getLogger(__name__)
__MODULE_NAME__ = "收藏转发 /sc"

# t.me 链接：https://t.me/user/123 或 https://t.me/c/123456/789（?参数自动忽略）
_TME_RE = re.compile(
    r'(?:https?://)?(?:www\.)?t(?:elegram)?\.me/(?:c/)?([^/\s?]+)/(\d+)',
    re.IGNORECASE,
)

_GET_TIMEOUT = 60        # 解析/取消息超时（秒）
# 下载超时按文件大小动态计算：每 10MB 给 60 秒，保底 600 秒（10 分钟），上限 7200 秒（2 小时）
_DL_BYTES_PER_SEC = 10 * 1024 * 1024 / 60
_DL_MIN_TIMEOUT = 600
_DL_MAX_TIMEOUT = 7200


def _dl_timeout(gm):
    """按消息媒体大小估算下载超时；无大小信息用保底值"""
    try:
        size = 0
        if getattr(gm, "document", None) and getattr(gm.document, "size", None):
            size = gm.document.size
        elif getattr(gm, "photo", None):
            # 照片用最大尺寸估算
            photo = gm.photo
            if getattr(photo, "sizes", None):
                size = max((getattr(s, "size", 0) or 0) for s in photo.sizes)
        if size > 0:
            t = int(size / _DL_BYTES_PER_SEC)
            return min(max(t, _DL_MIN_TIMEOUT), _DL_MAX_TIMEOUT)
    except Exception:
        pass
    return _DL_MIN_TIMEOUT


async def _call(desc, timeout, coro):
    """带超时的 MTProto 调用 + 日志打点"""
    logger.info("⏳ /sc 步骤: %s ...", desc)
    try:
        result = await asyncio.wait_for(coro, timeout=timeout)
        logger.info("✅ /sc 步骤: %s 完成", desc)
        return result
    except asyncio.TimeoutError:
        logger.error("❌ /sc 步骤: %s 超时（%s 秒）", desc, timeout)
        raise TimeoutError("%s 超时（%s 秒），请稍后重试" % (desc, timeout))


async def _fetch_album(client, entity, msg, msg_id):
    """相册整组：同 grouped_id 的消息全部拉取，按 id 排序；失败退化为单条。
    两段式：先 ±50 条内找同组；找不到再扩到 ±300。只碰相册附近，不扫全频道。"""
    group_id = getattr(msg, "grouped_id", None)
    if not group_id:
        return [msg]

    for radius in (50, 300):
        try:
            near = await _call(
                "相册整组 ±%s 条内查找" % radius,
                _GET_TIMEOUT,
                _get_messages(
                    client,
                    entity,
                    min_id=max(1, msg_id - radius),
                    max_id=msg_id + radius,
                ),
            )
        except Exception as e:
            logger.warning("⚠️ 相册整组 ±%s 拉取失败: %s", radius, e)
            return [msg]
        matched = [m for m in near if getattr(m, "grouped_id", None) == group_id]
        if len(matched) > 1 or radius == 300:
            group_msgs = matched if matched else [msg]
            # 去重，避免重复加文件
            seen_ids = set()
            unique_msgs = []
            for m in group_msgs:
                if m.id not in seen_ids:
                    seen_ids.add(m.id)
                    unique_msgs.append(m)
            group_msgs = unique_msgs
            group_msgs.sort(key=lambda m: m.id)
            return group_msgs
    return [msg]


async def _send_to_saved(client, group_msgs, tags_text, status=None):
    """下载到临时目录 → 重传到收藏夹。多文件自动成相册；下载超时自动重试 1 次。
    返回 (ok, err)"""
    temp_dir = tempfile.mkdtemp(prefix="sc_")
    try:
        local_files = []
        for i, gm in enumerate(group_msgs, 1):
            timeout = _dl_timeout(gm)
            if status:
                await status.edit_text(f"⏳ 正在下载第 {i}/{len(group_msgs)} 个文件...")
            path = None
            for attempt in (1, 2):
                try:
                    path = await _call(
                        "下载文件 %d/%d（超时 %d 秒）" % (i, len(group_msgs), timeout),
                        timeout,
                        client.download_media(gm, file=temp_dir),
                    )
                    break
                except asyncio.TimeoutError:
                    if attempt == 1:
                        logger.warning("⏳ 文件 %d/%d 下载超时，自动重试 1 次...", i, len(group_msgs))
                        if status:
                            await status.edit_text(f"⏳ 第 {i}/{len(group_msgs)} 个文件下载超时，正在重试...")
                        continue
                    return False, "文件 %d/%d 下载超时（已自动重试 1 次），请重新发送 /sc" % (i, len(group_msgs))
            if not path:
                return False, "文件下载失败（频道可能禁止下载）"
            local_files.append(path)
            if status:
                await status.edit_text(f"✅ 已下载 {i}/{len(group_msgs)} 个文件，继续...")

        total = len(local_files)
        if status:
            await status.edit_text(f"✅ {total}个文件全部下载完成，正在上传到收藏夹...")
        
        last_pct = [0]
        async def up_progress(current, total_size):
            pct = int(current * 100 / total_size)
            if pct - last_pct[0] >= 10:  # 每10%更新一次
                last_pct[0] = pct
                if status:
                    await status.edit_text(f"⬆️ 正在上传，已完成 {pct}%...")
        
        if len(local_files) == 1:
            await _send_file(client, "me", local_files[0], caption=tags_text or None, progress_callback=up_progress)
        else:
            await _send_file(client, "me", local_files, caption=tags_text or None, progress_callback=up_progress)
        return True, None
    except Exception as e:
        return False, str(e)
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


async def _send_smart(client, group_msgs, tags_text, status=None):
    """智能发送：先引用式（文件 id 直发，秒发不占磁盘）；
    受保护频道拒绝 → 自动降级下载→上传。返回 (ok, err, used_download)"""
    # 1) 引用式优先
    try:
        media_list = [gm.media for gm in group_msgs]
        if status:
            await status.edit_text("⏳ 正在尝试秒发（不下载）...")
        if len(media_list) == 1:
            await _send_file(client, "me", media_list[0], caption=tags_text or None)
        else:
            await _send_file(client, "me", media_list, caption=tags_text or None)
        return True, None, False
    except Exception as e:
        err = str(e)
        low = err.lower()
        # 只有禁转/保护类错误才降级下载；其它错误（网络/权限等）直接报错
        if not any(k in low for k in ("protected", "forward")):
            if status:
                await status.edit_text(f"❌ 发送失败: {err[:200]}")
            return False, err, False
        logger.info("🔁 引用式被拒（%s），降级为下载→上传", err[:80])
        if status:
            await status.edit_text("⚠️ 该群禁止转发，自动降级为下载后上传...")

    # 2) 降级：下载 → 上传（保护频道兜底）
    return (await _send_to_saved(client, group_msgs, tags_text, status)) + (True,)


async def handle_sc(update: Update, context: ContextTypes.DEFAULT_TYPE):
    manager = context.bot_data.get("manager")
    # 权限：仅管理员
    if not manager or not is_admin(update.effective_user.id, manager.config):
        await update.effective_message.reply_text("⛔ 仅管理员可用")
        return

    text = (update.effective_message.text or "").strip()
    parts = text.split(maxsplit=1)
    if len(parts) < 2:
        await update.effective_message.reply_text(
            "📎 <b>用法:</b> <code>/sc 链接</code>\n"
            "例: /sc https://t.me/cskmm1/5354\n"
            "功能: 转发相册/消息到收藏夹，只保留 #标签，不带转发标记",
            parse_mode="HTML",
        )
        return

    m = _TME_RE.search(parts[1])
    if not m:
        await update.effective_message.reply_text("❌ 链接格式不正确，应为 https://t.me/用户名/消息ID")
        return
    target, msg_id = m.group(1), int(m.group(2))
    # [FIX-20261212-R7] t.me/c/1234567890/123 抓到的是裸 ID，必须补 -100 才能解析实体
    target = normalize_target(target, parts[1])

    client = manager.mtproto_client.client if getattr(manager, "mtproto_client", None) else None
    if not client:
        await update.effective_message.reply_text("⚠️ MTProto 未就绪，请先 /mtlogin")
        return

    status = await update.effective_message.reply_text("⏳ 正在后台处理，不影响其他命令...")
    logger.info("🚀 /sc 开始: %s/%s", target, msg_id)

    # 后台异步执行下载发送，不堵塞主循环
    # [FIX-20261024-D-17] 已删除函数内重复 import asyncio（顶部已 import）
    async def _sc_background_task():
        try:
            # 1. 解析实体
            await status.edit_text("⏳ 1/5 正在解析频道/群...")
            entity = await _call(
                "解析频道/群 %s" % target,
                _GET_TIMEOUT,
                _get_entity(client, int(target) if str(target).lstrip("-").isdigit() else target),
            )

            # 2. 取目标消息
            await status.edit_text("⏳ 2/5 正在获取目标消息...")
            msg = await _call(
                "获取消息 %s" % msg_id,
                _GET_TIMEOUT,
                _get_messages(client, entity, ids=msg_id),
            )
            if not msg:
                await status.edit_text("❌ 消息不存在（可能已删除或无权限）")
                return
            if not getattr(msg, "media", None) or isinstance(msg.media, types.MessageMediaWebPage):
                await status.edit_text("❌ 该消息没有可转发的媒体")
                return

            # 3. 相册整组
            await status.edit_text("⏳ 3/5 正在查找相册整组文件...")
            group_msgs = await _fetch_album(client, entity, msg, msg_id)
            logger.info("📦 /sc 相册整组: %d 条", len(group_msgs))

            # 4. 提取 #标签
            await status.edit_text(f"⏳ 4/5 找到{len(group_msgs)}个文件，正在提取标签...")
            tags_text = ""
            for gm in group_msgs:
                t = promote_engine._extract_tags(getattr(gm, "message", "") or "")
                for tag in t.split():
                    if tag and tag not in tags_text.split():
                        tags_text = " ".join(filter(None, [tags_text, tag]))
            logger.info("🏷️ /sc 标签: %s", tags_text or "无标签")

            # 5. 智能发送
            await status.edit_text(f"⏳ 5/5 正在发送{len(group_msgs)}个文件到收藏夹...")
            ok, err, used_download = await _send_smart(client, group_msgs, tags_text, status)
            if not ok:
                await status.edit_text("❌ 转发到收藏夹失败: %s" % err)
                return

            mode = "下载-上传" if used_download else "引用式秒发"
            await status.edit_text(
                "✅ 已转发 %d 个文件到收藏夹（%s）\n🏷️ 标签: %s" % (len(group_msgs), mode, tags_text or "无标签")
            )
            logger.info("✅ /sc 完成: %s/%s → 收藏夹（%s），%d 个文件", target, msg_id, mode, len(group_msgs))
        except Exception as e:
            logger.error(f"/sc后台任务出错: {e}")
            await status.edit_text(f"❌ 处理失败: {e}")

    # 启动后台任务，用全局锁保证串行执行，避免MTProto连接冲突
    async def _sc_locked_task():
        async with _sc_lock:
            await _sc_background_task()
    from core.utils import create_task_safe
    create_task_safe(_sc_locked_task())


def register(manager):
    register_handler(CommandHandler("sc", handle_sc), __name__)
    logger.info("✅ [%s] 已注册", __MODULE_NAME__)
