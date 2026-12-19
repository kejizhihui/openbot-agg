# -*- coding: utf-8 -*-
"""【命令手册插件】commands_manual

把"OpenBot 全部命令"沉淀成一个正式插件，与其它插件同级、由 scanner 自动加载：
  - /cmds 命令：Telegram 内回复命令手册入口（Web 地址 + 常用命令速览）
  - /cmds Web 页面：7777 端口 http://<host>:7777/cmds 展示全部命令的用途/语法/示例
页面分两层（[2026-12-07] 修正旧注释：原先写“命令清单自动同步”，实际没有同步代码）：
  1) 手写模块（commands.html 里的 MOD 数组）：重点命令的用途/语法/示例，人工维护
  2) 自动同步区：前端拉 GET /cmds/api/commands → core.permission.collect_commands()
     现场扫 features/*/help.txt + tmp_plugins/*/help.txt，新插件上线即出现在列表里（标“新”）
"""
import logging
from telegram import Update
from telegram.ext import ContextTypes, CommandHandler
from core.command_registry import register_handler

logger = logging.getLogger(__name__)

# 插件名称（菜单/插件列表显示用）
__MODULE_NAME__ = "命令手册"

# Web 面板入口（同进程 7777 统一端口）
WEB_URL = "http://127.0.0.1:7777/cmds"


async def handle_cmds(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """/cmds 命令手册入口：返回 Web 地址 + Telegram 内常用命令速览"""
    await update.message.reply_text(
        "📖 <b>OpenBot 命令手册</b>\n\n"
        "全部命令（含用途/语法/示例）请在 Web 面板查看：\n"
        f"🌐 <code>{WEB_URL}</code>\n\n"
        "Telegram 里常用入口：\n"
        "• <code>/help</code> 帮助中心\n"
        "• <code>/help plugins</code> 插件与命令列表\n"
        "• <code>/dls</code> 下载任务\n"
        "• <code>/health</code> 体检（七段全量）\n",
        parse_mode="HTML",
    )


def register(manager):
    """插件注册入口（scanner 自动调用）"""
    logger.info("📖 加载命令手册插件（commands_manual）...")

    # 1. 注册 Web 路由（7777 /cmds 页面）——插件自己注册，core 不反向依赖
    if manager.web_app:
        try:
            from .routes import register_routes
            register_routes(manager.web_app)
            logger.info("✅ commands_manual web 路由已注册（/cmds）")
        except Exception as e:
            logger.warning(f"⚠️ commands_manual web 路由注册失败: {e}")

    # 2. 注册 /cmds 命令
    try:
        register_handler(CommandHandler("cmds", handle_cmds), __name__)
        logger.info("✅ /cmds 命令已注册")
    except Exception as e:
        logger.warning(f"⚠️ /cmds 命令注册失败: {e}")

    logger.info("✅ 命令手册插件加载完成")
