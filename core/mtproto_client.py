#openbot\core\mtproto_client.py
import logging
import os
import time  # [2026-12-29] 换号/导入会话时备份文件命名
import asyncio
from telethon import TelegramClient
from typing import Optional, Tuple

logger = logging.getLogger(__name__)

def _parse_proxy(proxy_url: str) -> Optional[Tuple]:
    """
    解析代理 URL 为 Telethon 所需的元组格式。
    支持: socks5://127.0.0.1:1080  /  http://127.0.0.1:7890
    也支持带认证: socks5://user:pass@127.0.0.1:1080
    """
    if not proxy_url:
        return None
    try:
        from urllib.parse import urlparse
        parsed = urlparse(proxy_url.strip())
        proxy_type = parsed.scheme.lower()  # socks5 / http / socks4
        host = parsed.hostname
        port = parsed.port
        if not host or not port:
            logger.warning(f"⚠️ 代理地址格式无效: {proxy_url}")
            return None
        # Telethon 代理元组: (type, host, port, rdns=True, username, password)
        rdns = True
        username = parsed.username or None
        password = parsed.password or None
        return (proxy_type, host, port, rdns, username, password)
    except Exception as e:
        logger.warning(f"⚠️ 解析代理地址失败: {e}")
        return None

class MTProtoClient:
    def __init__(self, api_id: int, api_hash: str, loop=None, proxy: Optional[str] = None):
        self.api_id = api_id
        self.api_hash = api_hash
        
        session_dir = "sessions"
        os.makedirs(session_dir, exist_ok=True)
        self.session_path = os.path.join(session_dir, "openbot") 
        
        # 连接锁：防止多个协程并发调用 connect() 导致 Telethon 内部竞态条件
        # 错误表现: RuntimeError: readexactly() called while another coroutine is already waiting for incoming data
        self._connect_lock = asyncio.Lock()
        
        # 代理逻辑：配了 PROXY 就走代理，没配就直连（不自动检测系统代理）
        proxy_tuple = _parse_proxy(proxy) if proxy else None
        # [2026-12-29] 记下 loop 与代理参数：换号/导入会话后要原样重建实例，缺这两项会回到直连
        self.loop = loop
        self.proxy_tuple = proxy_tuple
        if proxy_tuple:
            # [FIX-20261024-A-19] 代理配置日志降 DEBUG（host:port 非敏感但启动期 INFO 冗余）
            logger.debug(f"🔌 MTProto 已配置代理: {proxy_tuple[0]}://{proxy_tuple[1]}:{proxy_tuple[2]}")
        else:
            logger.warning("⚠️ MTProto 未配置代理，将直连 Telegram（容器/服务器需有外网）")
        
        # 💡 对齐 loop 并保持暴力连接参数
        self.client = TelegramClient(
            self.session_path,
            api_id,
            api_hash,
            loop=loop,
            proxy=proxy_tuple,
            connection_retries=10, 
            # 💡 重连间隔 2s→5s：降低代理节点抖动时的重连风暴频率，
            #    给 TIME_WAIT 连接释放时间，避免本地端口耗尽 (WinError 10048)
            retry_delay=5,
            auto_reconnect=True,
            sequential_updates=False,   
            timeout=10,
            receive_updates=True,
            # [2026-12-30] 关掉 Telethon 自己"偷偷睡"的重试：默认 60 秒内的 FloodWait 由它
            #   内部 sleep 后重发，日志和我们的限流闸都看不到 → 表现为"忽快忽慢、撞墙次数对不上"。
            #   设 0 全部抛给我们，由 core/flood_guard 统一记秒数、统一静默。
            flood_sleep_threshold=0
        )
    
    async def ensure_connected(self, timeout: float = 10.0) -> bool:
        """
        确保客户端已连接，带异步锁防止并发连接。
        所有需要连接的地方都应调用此方法，不要直接调用 client.connect()
        """
        async with self._connect_lock:
            if self.client.is_connected():
                return True
            try:
                await asyncio.wait_for(self.client.connect(), timeout=timeout)
                return True
            except Exception as e:
                logger.error(f"❌ MTProto 连接失败: {e}")
                # 清理可能的"半死"连接状态，避免下次 connect 被残留状态卡住
                try:
                    if self.client.is_connected():
                        await self.client.disconnect()
                except Exception:
                    pass
                return False
    
    async def reconnect(self, timeout: float = 15.0) -> bool:
        """强制重建连接：断开当前连接（清理 telethon 死状态）后重新 connect。
        场景：telethon 自动重连失败达上限（connection_retries）后停止自动重连，
        is_connected()=False 且后续请求全部失败，必须手动重建才能恢复。
        由 core/download_engine 的网络监控在连续探测失败时调用。"""
        async with self._connect_lock:
            try:
                if self.client.is_connected():
                    await self.client.disconnect()
            except Exception:
                pass
            try:
                await asyncio.wait_for(self.client.connect(), timeout=timeout)
                logger.info("✅ MTProto 连接已重建")
                return True
            except Exception as e:
                logger.error(f"❌ MTProto 重建连接失败: {e}")
                return False

    async def reset_client(self, backup: bool = True) -> bool:
        """[2026-12-29] 重建 Telethon 客户端实例（换号 / 导入会话后必须走这里）。

        原因：Telethon 的 log_out() 会删掉 session 文件并把原 client 变成不可用
        （源码注释原话：The client is unusable after logging out and a new instance
        should be created），所以退出登录后必须换一个新实例才能接着登别的号。
        """
        async with self._connect_lock:
            try:
                if self.client and self.client.is_connected():
                    await self.client.disconnect()
            except Exception:
                pass
            path = self.session_path + ".session"
            try:
                if os.path.exists(path) and backup:
                    bak = path + ".bak-" + time.strftime("%Y%m%d-%H%M%S")
                    os.replace(path, bak)
                    logger.info(f"🗂 旧 session 已备份: {os.path.basename(bak)}")
            except Exception as e:
                logger.warning(f"⚠️ 备份 session 失败（继续重建）: {e}")
            try:
                self.client = TelegramClient(
                    self.session_path,
                    self.api_id,
                    self.api_hash,
                    loop=self.loop,
                    proxy=self.proxy_tuple,
                    connection_retries=10,
                    retry_delay=5,
                    auto_reconnect=True,
                    sequential_updates=False,
                    timeout=10,
                    receive_updates=True,
                )
            except Exception as e:
                logger.error(f"❌ 重建 Telethon 实例失败: {e}")
                return False
            logger.info("🔄 Telethon 实例已重建（session 文件路径不变）")

        # 锁已释放，再连接（ensure_connected 内部还要拿同一把锁，不能嵌套）
        ok = await self.ensure_connected(timeout=15.0)
        if ok:
            try:
                self.client.max_concurrent_transfers = 16
            except Exception:
                pass
        return ok

    async def start(self) -> bool:
        try:
            if not await self.ensure_connected(timeout=10.0):
                return False
            
            self.client.max_concurrent_transfers = 16
            
            # 💡 只有在已授权情况下才拉取 dialogs，否则登录前拉取会报错
            if await self.client.is_user_authorized():
                await self.client.get_dialogs(limit=1)
            
            logger.info("✅ MTProto 物理引擎已就绪")
            return True
        except Exception as e:
            logger.error(f"❌ MTProto 启动连接失败: {e}")
            return False

    async def is_authorized(self) -> bool:
        try:
            if not await self.ensure_connected(timeout=5.0):
                return False
            return await self.client.is_user_authorized()
        except Exception:
            return False

    async def ensure_ready(self, timeout: float = 10.0) -> bool:
        """
        统一"问"接口：MTProto 是否就绪（连接 + 授权一步到位）。
        所有需要 MTProto 的插件/调用点都应只问这个方法，不要各自判断。
        返回 True = 已连接且已登录，可直接干活；False = 未就绪（原因已记录日志）。
        """
        if not await self.ensure_connected(timeout=timeout):
            logger.warning("⚠️ MTProto 未就绪：连接失败（检查网络/代理）")
            return False
        try:
            if not await self.client.is_user_authorized():
                logger.warning("⚠️ MTProto 未就绪：账号未登录，请先 /mtlogin")
                return False
        except Exception as e:
            logger.warning(f"⚠️ MTProto 未就绪：授权检查异常 {e}")
            return False
        return True

    async def stop(self) -> None:
        if self.client and self.client.is_connected():
            await self.client.disconnect()
            logger.info("🔌 MTProto 已安全断开")
