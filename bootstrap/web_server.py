#openbot/bootstrap/web_server.py
"""Web服务 + Cloudflare隧道启动封装（bootstrap层负责编排，main.py不关心细节）"""
import threading
import logging

logger = logging.getLogger(__name__)

_SETTINGS_ROUTES_ONCE = False
_ASSETS_ROUTES_ONCE = False


def _ensure_assets_routes(app):
    """[2026-12-30] 数据与插件页（/assets）也由 bootstrap 统一注册：
    投喂箱 / 知识库 / 临时插件 的浏览、下载、打包、上传。幂等。"""
    global _ASSETS_ROUTES_ONCE
    if _ASSETS_ROUTES_ONCE:
        return
    try:
        from features.assets.routes import register_routes
        register_routes(app)
        _ASSETS_ROUTES_ONCE = True
    except Exception as e:
        logger.warning(f"⚠️ 数据与插件页路由注册失败（该页不可用，bot 不受影响）: {e}")


def _ensure_settings_routes(app):
    """[2026-12-30] 配置页路由由 bootstrap 统一注册（不依赖插件扫描时序）：
    /setup（首次向导）、/settings（系统配置页）、/api/setup/*、/api/settings/*。
    幂等：模块内有自己的 flag，重复调用只注册一次。"""
    global _SETTINGS_ROUTES_ONCE
    if _SETTINGS_ROUTES_ONCE:
        return
    try:
        from features.settings.routes import register_routes
        register_routes(app)
        _SETTINGS_ROUTES_ONCE = True
    except Exception as e:
        logger.warning(f"⚠️ 配置页路由注册失败（配置页不可用，但 bot 不受影响）: {e}")


def start_web_server():
    """后台启动core FastAPI Web服务（端口7777）"""
    try:
        import uvicorn
        from core.web_server import app
        _ensure_settings_routes(app)
        _ensure_assets_routes(app)
        logger.info("🌐 正在启动 Web 服务 (端口7777)...")
        uvicorn.run(app, host="0.0.0.0", port=7777, log_level="warning")
    except Exception as e:
        logger.error(f"❌ Web服务启动失败: {e}")


def start_web_with_tunnel():
    """启动Web服务（后台线程）。
    说明：公网隧道由独立 openbot-tunnel 容器负责（cloudflared + 1314 控制口），
    bot 不再自己起 cloudflared，避免与 tunnel 容器重复起第二条隧道导致地址混乱。
    公网地址由 /clweb 插件从 TUNNEL_API_URL 读取。"""
    threading.Thread(target=start_web_server, daemon=True).start()


def start_setup_web():
    """[2026-12-30] SETUP 模式专用：只起 Web（配置页 + 首次向导），不连 bot / 不起隧道。
    配置保存后由 setup 路由触发 os.execv 进程自重启，走 NORMAL。"""
    threading.Thread(target=start_web_server, daemon=True).start()
