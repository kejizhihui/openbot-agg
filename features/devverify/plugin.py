# -*- coding: utf-8 -*-
"""
【豆包验证插件】devverify
专门给豆包（AI）用的验证插件，在主进程内运行，直接使用主进程Telegram client
"""
import logging
import asyncio

__MODULE_NAME__ = "AI 调试"

logger = logging.getLogger(__name__)


def register(manager):
    """插件注册入口"""
    logger.info("🔧 加载豆包验证插件（devverify）...")

    # 注册web路由（插件自己注册，core不反向依赖）
    if manager.web_app:
        try:
            from .web_routes import register_routes
            register_routes(manager.web_app)
            logger.info("✅ devverify web路由已注册")
        except Exception as e:
            logger.warning(f"⚠️ devverify web路由注册失败: {e}")

    # 启动请求消费循环（主进程里跑，直接使用主进程已登录的MTProto client）
    try:
        from .devverify_bridge import consume_requests, ensure_table
        from core.utils import create_task_safe
        ensure_table()
        # [FIX-20261212-R6] 热重载要让新代码生效：旧循环还活着时"有活就跳过"会让
        #   /reload_plugins 之后仍然跑旧逻辑。改成：先停旧的，再起新的，并登记给 reload_registry。
        try:
            from core import reload_registry
            _old = getattr(manager, "_devverify_consumer_task", None)
            if _old is not None and not _old.done():
                _old.cancel()
                logger.info("🔄 热重载：已取消旧的 devverify 消费循环")
        except Exception:
            reload_registry = None
        manager._devverify_consumer_task = create_task_safe(consume_requests(manager))
        if reload_registry:
            reload_registry.register_task("features.devverify.plugin", manager._devverify_consumer_task)
        logger.info("✅ devverify 请求消费循环已启动（主进程内运行，无独立子进程）")
    except Exception as e:
        logger.warning(f"⚠️ devverify 请求消费循环启动失败: {e}")

    # 注册/ai AI助手命令
    try:
        from telegram.ext import CommandHandler
        from core.command_registry import register_handler
        from .ai_commands import ai_command, aimodels_command, aimodel_command
        register_handler(CommandHandler("ai", ai_command), __name__)
        register_handler(CommandHandler("aimodels", aimodels_command), __name__)
        register_handler(CommandHandler("aimodel", aimodel_command), __name__)
        logger.info("✅ /ai /aimodels /aimodel 命令已注册")
    except Exception as e:
        logger.warning(f"⚠️ /ai命令注册失败: {e}")

    # 启动自主巡检后台循环（确定性健康检查，不调LLM省token，异常才通知）
    try:
        from core.utils import create_task_safe
        from .self_check import self_check_loop
        # [FIX-20261209-A7] 同上：巡检循环同样只允许一个在跑
        _old_sc = getattr(manager, "_devverify_self_check_task", None)
        if _old_sc is None or _old_sc.done():
            manager._devverify_self_check_task = create_task_safe(self_check_loop(manager))
            logger.info("✅ 自主巡检循环已启动（每15分钟健康检查）")
        else:
            logger.info("ℹ️ 自主巡检循环已运行，跳过重复启动")
    except Exception as e:
        logger.warning(f"⚠️ 自主巡检循环启动失败: {e}")

    logger.info("✅ 豆包验证插件加载完成")
