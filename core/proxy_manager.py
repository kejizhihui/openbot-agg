#openbot\core\proxy_manager.py
"""
【core 代理占位模块 / 内置 mihomo 已下线】

[2026-12-30] 内置 mihomo + 订阅（SUB_URL / MIHOMO_ENABLED）整段代码已删除，原因：
  - 现网代理统一由外部容器提供（PROXY=http://openbot-clash:7897），或按需直连；
  - 原分支依赖镜像里并不存在的 bin/mihomo，默认又是关闭，属于永远走不到的死代码。

start() / stop() 保留为空实现，只是为了兼容 bootstrap/launcher.py 的调用，
不再读任何环境变量、不再起任何子进程、不再有看护线程。
"""
import logging

logger = logging.getLogger(__name__)


def start() -> bool:
    """空实现：代理由外部容器/或直连提供，这里永远算"就绪"。"""
    logger.info("🔌 代理走外部配置（PROXY）或直连，内置 mihomo 已移除，跳过")
    return True


def stop() -> None:
    """空实现：没有需要回收的内置代理进程。"""
    return None
