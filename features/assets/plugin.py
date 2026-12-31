#openbot\features\assets\plugin.py
"""数据与插件入口：/assets 命令只给网页地址（真上传/下载在网页里做）。

路由由 bootstrap/web_server.py 统一注册（features/assets/routes.py），
所以即使插件加载失败，/assets 页面也不会消失。
"""
import logging

from telegram import Update
from telegram.ext import ContextTypes, CommandHandler

from core.command_registry import register_handler
from core.utils import is_admin

logger = logging.getLogger(__name__)

__MODULE_NAME__ = "数据与插件"


async def cmd_assets(update: Update, context: ContextTypes.DEFAULT_TYPE):
    manager = getattr(cmd_assets, "manager", None)
    if manager is None:
        from core.context import get_manager
        manager = get_manager()
    cfg = manager.config if manager else None
    admin_id = update.effective_user.id
    if cfg is not None and not is_admin(admin_id, cfg):
        await update.message.reply_html("🚫 <b>权限不足</b>")
        return
    host = ((cfg.get("WEB_HOST") if cfg else "") or "192.168.1.212").strip()
    port = ((cfg.get("WEB_PORT") if cfg else "") or "7777").strip()
    await update.message.reply_html(
        "📦 <b>数据与插件在网页里管</b>\n"
        f"<code>http://{host}:{port}/assets</code>\n\n"
        "投喂箱 / 知识库 / 临时插件：能看、能下载（可整包 zip）、能上传。\n"
        "上传同名文件 = 替换（替换前自动留快照）。"
    )


def register(manager):
    cmd_assets.manager = manager
    register_handler(CommandHandler("assets", cmd_assets), __name__)
    logger.info(f"✅ [{__MODULE_NAME__}] /assets 已就绪（页面：/assets）")
