# -*- coding: utf-8 -*-
"""
【插件】/look - 群文件查看器（HTML 表格导出）
"""
import logging
import os

logger = logging.getLogger(__name__)
__MODULE_NAME__ = "群文件查看器"

# [FIX-20261024-D-15] 已删除死常量 BASE_DIR（0 使用）
from core.database import DOWNLOAD_DIR
os.makedirs(DOWNLOAD_DIR, exist_ok=True)

def register(manager):
    # 原 /look 命令已移除：群文件查询走 Web 面板
    # 架构重构：注入主进程 manager/loop，logic 写请求后直接 trigger 执行（不再定时轮询）
    from features.gfiles import context as gcontext
    gcontext.setup(manager)
    # 注册web路由（插件自己注册，core不反向依赖）
    if manager.web_app:
        try:
            from features.gfiles.routes import register_routes
            register_routes(manager.web_app)
            logger.info("✅ gfiles web路由已注册")
        except Exception as e:
            logger.warning(f"⚠️ gfiles web路由注册失败: {e}")
    # 架构重构：不再单独开 7777 子进程，面板路由已并入 core 统一 web（core/web_server.py + features/gfiles/routes.py）
    try:
        from features.gfiles.dialog_sync import register_dialog_sync
        register_dialog_sync(manager)
    except Exception as e:
        logger.warning(f"⚠️ 对话列表同步失败: {e}")
    try:
        from features.gfiles.group_browse import register_worker
        register_worker(manager)
    except Exception as e:
        logger.warning(f"⚠️ Web请求循环失败: {e}")
    logger.info(f"✅ [{__MODULE_NAME__}] 已就绪")
