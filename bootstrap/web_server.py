#openbot/bootstrap/web_server.py
"""Web服务 + Cloudflare隧道启动封装（bootstrap层负责编排，main.py不关心细节）"""
import threading
import logging

logger = logging.getLogger(__name__)


def start_web_server():
    """后台启动core FastAPI Web服务（端口7777）"""
    try:
        import uvicorn
        from core.web_server import app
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
