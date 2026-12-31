#openbot\features\settings\plugin.py
"""[2026-12-30] 配置中心：/settings 聊天命令已下线，网页 /settings 页保留。

- 网页路由由 bootstrap/web_server.py 统一注册（features/settings/routes.py），
  本插件不注册任何命令，/settings 与 /setup 两个页面照样能打开；
- /settings 页面不再提供「重新进入 SETUP」入口（后端接口保留、无 UI 入口）；
- 页面地址从导航首页 `/` 或 /help 里看，不再用聊天命令提示。
"""
import logging

logger = logging.getLogger(__name__)

__MODULE_NAME__ = "系统配置（仅网页）"


def register(manager):
    # 不再注册聊天命令；保留 register 让插件扫描不报“无入口”
    logger.info("✅ [%s] 网页配置中心已就绪（/settings、/setup，无聊天命令）", __MODULE_NAME__)
