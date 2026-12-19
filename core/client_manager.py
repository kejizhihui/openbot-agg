#openbot\core\client_manager.py
import logging
import asyncio
import time
from typing import Optional
import httpx
from telegram.ext import Application, ExtBot
from telegram.request import HTTPXRequest
from telegram.error import NetworkError, TimedOut, Conflict
from core.mtproto_client import MTProtoClient
from core.plugin_scanner import load_plugins

logger = logging.getLogger(__name__)

# 🚨 Bot 网络断连标志：轮询失败时置 True，轮询成功时检测到则提示恢复并复位
_bot_network_down = False
_bot_fail_streak = 0  # 连续轮询失败次数（用于降噪告警与恢复提示）
# [FIX-20261123] 连续探测失败达此阈值即"不依赖探测成功"强制重建轮询（8 轮 · 每轮约 11s ≈ 90s）
_BOT_FAIL_REBUILD_THRESHOLD = 8

# 轮询状态时间戳（仅用于日志诊断/告警；轮询自愈完全由 PTB 原生 network_retry_loop 负责，见 _network_monitor）
_bot_last_update = 0.0     # 最后一次有 update 进入系统的时间戳（0=尚未收到过）
_bot_poll_ok = 0.0         # 最近一次 get_updates 成功返回（含空）的时间戳 → 轮询活性的准确判据（[FIX-20261026-B]）
_ORIG_GET_UPDATES = None   # get_updates 原实现（[FIX-20261026-B] 仅记录成功返回，不改轮询逻辑）
_bot_start = 0.0           # bot 轮询启动时间戳（诊断用）
_ORIG_PROCESS_UPDATE = None
_cmd_pending_monotonic = 0.0  # 最近一条"已进入但未处理完成"的命令的进入时刻（0=无未完成命令）；用于"命令处理卡死"检测

# [FIX-20261214-G] 启动宽限期：进程启动后的前 N 秒不做"轮询活性心跳超时"判定。
#   实测背景（beta.2.16，2026-12-14）：容器重启后约 30s 报一次"轮询活性心跳超时 → 强制重建 PTB"，
#   但 3s 内自愈。根因：启动阶段做了大量初始化（扫插件/同步命令菜单/MTProto 登录检查/落库），
#   事件循环被同步工作挤占，start_polling 之前的一次 getUpdates（PTB 初始化清理 webhook/丢弃积压）
#   已经把 _bot_poll_ok 刷成非 0，随后 30s 内没有长轮询返回 → 被判僵死。
#   启动窗口内这类"假僵死"没有诊断价值，跳过判定即可；超过宽限期后逻辑完全不变。
_POLL_ACTIVITY_GRACE_SECONDS = 90.0
_PROCESS_START = time.time()   # 进程启动时刻（模块导入即赋值），用于启动宽限期判定
_poll_grace_logged = False     # 宽限期日志只打一次，避免每轮刷屏

# [FIX-20261201-E] 轮询重建互斥锁：_force_rebuild_poll 有三个触发点（网络恢复/探测失败累积/
#   心跳超时），一次重建最长 8+15+20=43s，而监控循环 5s 一轮 → 无锁时两个重建并发，
#   两个 start_polling 并存 → Telegram 回 409（历史日志出现过 26 次"轮询冲突"）。
_REBUILD_LOCK = asyncio.Lock()

# [FIX-20261024-A-02] 已按红线拆除 _rebuild_poll_http 及 _wrapped_get_updates monkey-patch，
# 轮询池整体重建与 30s 超时打补丁全部移除，恢复 ExtBot.get_updates 原样，交回 PTB 官方 network_retry_loop。
# 同时删除不再使用的诊断变量：_ORIG_GET_UPDATES / _bot_last_poll / _dead_since /
# _last_poll_restart / _down_start_mono / _last_forced_rebuild_mono / _verify_task_mono。


def _on_polling_error(exc):
    """轮询层错误拦截：网络类错误只提示一句，不打印整段 traceback 堆栈。
    说明：PTB 的轮询循环本身会无限自动重试（max_retries<0），网络恢复后自动恢复连接，
    因此这里只需提示"网络断开"，不需要让用户看一长串堆栈。"""
    global _bot_network_down, _bot_fail_streak
    if isinstance(exc, (NetworkError, TimedOut)):
        _bot_network_down = True
        _bot_fail_streak += 1
        if _bot_fail_streak >= 3 and _bot_fail_streak % 3 == 1:
            # 降噪告警：连续失败多轮只偶尔带累计次数提示，避免刷屏
            logger.warning(
                f"⚠️ 与 Telegram Bot API 连接中断，正在自动重连"
                f"（连续第 {_bot_fail_streak} 次失败；长时间不恢复请检查代理节点）...")
        else:
            logger.warning("⚠️ 与 Telegram Bot API 连接中断，正在自动重连...")
    elif isinstance(exc, Conflict):
        # 同一 token 被多个实例轮询：只提示一句，不打印整段 traceback
        logger.error("❌ Bot 轮询冲突：检测到另一个实例在运行（同一 token 重复轮询）。请只保留一个 main.py 进程。")
    else:
        logger.error("❌ Bot 轮询异常", exc_info=exc)

async def _on_update_error(update, context):
    """更新处理层错误拦截：网络类错误只提示一句，其他异常保留完整 traceback。"""
    exc = context.error
    if isinstance(exc, (NetworkError, TimedOut)):
        logger.warning("⚠️ 回复/处理更新时网络中断，正在自动重连...")
    else:
        logger.error("❌ Bot 更新处理异常", exc_info=exc)

class _SafePollRequest(HTTPXRequest):
    """get_updates 强制底层读超时（根治半死连接永久挂起，beta.1.67）。

    PTB 对 getUpdates 显式传 read_timeout=None（长轮询无限读语义），do_request 里
    isinstance(None, DefaultValue)=False 不触发默认值替换 → 底层 read 永不超时。
    后果（2026-10-27 实测铁证）：网络抖动后 TG 那条半死 TCP 连接被 keep-alive 复用，
    get_updates 永久挂起不抛错，轮询活性超时飙到 13000s+，协程取消不动、强制重建
    连 stop() 都超时失败，只能重启容器恢复。

    这里只做一件事：get_updates 必给底层 read_timeout。正常长轮询 timeout=5 秒内
    TG 必返回空刷新。read_timeout 必须 > start_polling timeout(=5)，否则两者同值、
    边界重合，服务器 ~5s 返回前读超时先触发 → 误杀正常轮询。
    （beta.1.69：5s→15s。实测铁证：beta.1.68 的 5s 与 timeout=5 冲突，get_updates
    无法稳定返回、每 ~34s 强制重建刷屏、43 次重建 0 次恢复，13:20 恶化至僵死命令链断
    （handler 0 次、重建失败 stop 卡死）；15s > 5s 留足边界，正常轮询 5s 返回不误杀，
    真半死连接 15s 必抛 TimedOut → 触发 PTB network_retry_loop 换新连接自愈。
    回退拍板：原用户拍板 5s，经 10-28 僵死实证 5s 过短误杀，故提回 15s）
    """
    _POLL_READ_TIMEOUT = 15.0

    async def do_request(self, url, method, request_data=None,
                         read_timeout=None, write_timeout=None,
                         connect_timeout=None, pool_timeout=None):
        # beta.1.68 修正：method 是 HTTP 动词(GET/POST)，PTB 的 getUpdates 是走
        # url 路径（.../bot<token>/getUpdates），此前误判 method=="getUpdates" 永不命中，
        # 5s 读超时从未生效（2026-10-28 轮询僵死 2h+ 实证根因）。改按 url 判定。
        if url.rstrip('/').endswith('/getUpdates'):
            read_timeout = self._POLL_READ_TIMEOUT
        return await super().do_request(
            url, method, request_data,
            read_timeout, write_timeout, connect_timeout, pool_timeout,
        )


class ClientManager:
    def __init__(self, config, loop):
        self.config = config
        self.loop = loop
        self.bot_app: Optional[Application] = None
        self.mtproto_client: Optional[MTProtoClient] = None
        self.web_app = None  # FastAPI app对象，插件自己注册路由
        self.shutdown_callbacks = []  # 停机回调列表，插件可以注册
        self._monitor_stop = asyncio.Event()   # MTProto 状态监控的停止事件
        self._monitor_task: Optional[asyncio.Task] = None
        self._last_mt_reconnect = 0.0   # 上次 MTProto 强制重建时间戳（节流 30s）
        self._last_poll_rebuild = 0.0   # [方案C] 上次 PTB 轮询强制重建时间戳（节流 30s）

    async def start_all(self) -> None:
        """启动系统：按顺序初始化 Bot 和 MTProto"""
        # 统一读取代理配置：配了 PROXY 就走代理，没配就直连（Bot 和 MTProto 共用同一套）
        # config.get() 已内部覆盖 .env 与系统环境变量，无需再重复 or os.environ.get
        proxy_url = self.config.get("PROXY")

        # 1. 初始化 Bot 实例
        # 💡 显式配置 HTTPXRequest（替代 builder.proxy）：
        #    - pool_timeout 从默认 1.0s 放大到 30s：连接池短暂繁忙时不再误判 TimedOut
        #    - read_timeout 放宽到 30s：代理下 getUpdates 长轮询/大响应需要更久
        #    - httpx_kwargs.limits 禁用 keep-alive（max_keepalive_connections=0）：
        #      每次请求新建连接，避免复用被 Clash/代理空闲关闭的"死连接"导致 get_updates 卡死
        #      （实测：代理下长轮询复用死连接会出现 ConnectError: getaddrinfo failed / 无限挂起）
        builder = Application.builder().token(self.config.get("BOT_TOKEN"))
        bot_proxy = httpx.Proxy(url=proxy_url) if proxy_url else None
        # 🚨【根治连接池饿死】(beta.1.16)：按 PTB 官方 ApplicationBuilder 推荐方式对齐。
        # 官方明确：异步并发请求（create_task/JobQueue/concurrent_updates）数量远超连接池时，
        # 仅调大 pool_timeout 不够；应把 concurrent_updates + connection_pool_size + pool_timeout
        # 三者按实际合理设置（官方 connection_pool_size 默认 256）。
        # 本版改动（对齐官方 v22.5 文档）：
        #   1) biz_request（业务发送池）  connection_pool_size 64 → 256（官方默认），pool_timeout 30
        #   2) 新增 builder.concurrent_updates(32)：允许命令 handler 并发处理，不被池子/队列卡死
        #   3) poll_request（get_updates 轮询专用池）独立 4 连接、pool_timeout 60（官方 get_updates_pool_timeout 默认仅 1，我们放宽防饿死）
        # 业务池再大也占不满自己的并发上限；命令轮询走独立池永远抢得到连接 → 彻底根治饿死，无需每天重启。
        # ⚠️ 两套都必须走代理（否则直连 api.telegram.org 被墙，轮询卡死）。
        biz_request = HTTPXRequest(
            proxy=bot_proxy,
            connection_pool_size=256,
            pool_timeout=30.0,
            read_timeout=30.0,
            connect_timeout=8.0,
            write_timeout=20.0,
            media_write_timeout=60.0,
            httpx_kwargs={
                # 🚨 beta.1.65【根治出站回复偶发 ConnectError（2026-10-26 实测铁证）】：此前业务池
                #   max_keepalive_connections=0（keep-alive 关闭）→ bot 回复（Ping 回复/命令回复）每次
                #   新建到 clash 的连接，clash 抖动时高频建连部分失败 → 偶发 ConnectError/TimedOut。
                #   开启 keep-alive（256）让业务连接复用，出站回复稳定。
                "limits": httpx.Limits(max_connections=256, max_keepalive_connections=256),
            },
        )
        # 🚨 beta.1.67【根治半死连接永久挂起】：用 _SafePollRequest 给 get_updates 强制
        #   底层读超时 15s（见类定义）。PTB 默认 getUpdates read_timeout=None（无限读），
        #   半死连接永不抛错 → 此前的重建/活性检测全无效，只能重启恢复。本版从连接层根治。
        poll_request = _SafePollRequest(
            proxy=bot_proxy,
            # 🚨 beta.1.33【根治占池】：connection_pool_size 4 → 32。
            #   铁证（10-18 实测）：asyncio.wait_for 在协程不响应取消时卡死，get_updates 挂起 8h，
            #   残留的"占池连接"会让后续请求 Pool timeout。轮询池加大到 32 连接后，
            #   即使个别 get_updates 卡住占连接，新 get_updates 仍能拿到空闲连接发出请求，
            #   配合 asyncio.wait 兜底（超时立即抛+重建池）彻底杜绝"永久占池僵死"。
            # 🚨 beta.1.63【根治连接饿死复现（2026-10-26 实测铁证）】：此前 max_keepalive_connections=0
            #   禁用 keep-alive → 每次 get_updates 都新建到 clash 的连接（clash 日志实测每 1-3s 新建一个，
            #   源端口全不同），clash 抖动时高频建连部分失败 → ConnectError/Pool timeout → 命令链路断。
            #   开启 keep-alive（max_keepalive_connections=32）让轮询复用连接，建连频率骤降，根治饿死。
            #   keep_alive 0→32；pool_timeout/read_timeout 维持 30s（beta.1.62 已放宽）。
            connection_pool_size=32,
            pool_timeout=30.0,
            read_timeout=30.0,
            connect_timeout=8.0,
            write_timeout=20.0,
            media_write_timeout=60.0,
            httpx_kwargs={
                "limits": httpx.Limits(max_connections=32, max_keepalive_connections=32),
            },
        )
        builder = builder.request(biz_request)
        # 🚨【PTB 官方推荐】concurrent_updates：允许 update 并发处理，配合 connection_pool_size
        #      与 pool_timeout 三件套从源头避免"并发请求远超连接池导致饿死"。设 32（官方 True=256，
        #      按本项目下载/转发后台任务并发量取 32 折中，命令 handler 不依赖顺序可安全并发）。
        builder = builder.concurrent_updates(32)
        # 🚨【关键修复】get_updates 轮询必须走代理！(2026-10-04)
        # 否则 PTB 默认给 get_updates 建一个独立请求：proxy=None（直连被墙）
        # + pool_timeout=1 + connection_pool_size=1，导致：
        #   1) 轮询直连 api.telegram.org 被墙 → connect 超时/卡死 → 命令堆积无响应
        #   2) 连接池仅 1 个连接且 1 秒超时 → "All connections in the pool are occupied"
        # 这是"断网重连后/转发视频后命令无响应"的真正根因（monkey patch 实测证实）
        # beta.1.15 起：轮询用独立专用池（poll_request），与业务池隔离，根治连接池饿死。
        builder = builder.get_updates_request(poll_request)
        if proxy_url:
            # [FIX-20261024-A-05] 代理 URL 日志只打 scheme://host:port，认证信息掩码，避免凭据入日志
            try:
                from urllib.parse import urlparse
                _pu = urlparse(proxy_url)
                _masked = f"{_pu.scheme}://{_pu.hostname}:{_pu.port}" if _pu.hostname else proxy_url.split("://")[0] + "://***"
            except Exception:
                _masked = "***"
            logger.info(f"🔌 Bot API 已配置代理: {_masked}")
        else:
            logger.warning("⚠️ Bot API 未配置代理，将直连 Telegram（容器/服务器需有外网）")
        self.bot_app = builder.build()
        # 🚨 注册更新处理层错误处理器：网络中断只提示一句，其他异常保留完整 traceback
        self.bot_app.add_error_handler(_on_update_error)
        # 🚨 hook Application.process_update：每次有 update 进入系统就记录时间戳，
        #      供 _network_monitor 的"轮询僵死"检测使用（class 级 patch，项目只有一个实例）。
        global _ORIG_PROCESS_UPDATE
        if _ORIG_PROCESS_UPDATE is None:
            _ORIG_PROCESS_UPDATE = Application.process_update
            async def _wrapped_process_update(self, update, *a, **kw):
                global _bot_last_update
                _bot_last_update = time.time()
                # 🚨 命令让行：检测命令/回调，置"命令活跃"标志，让转发/下载等后台任务让行
                #   根治「转发占满连接池 → 命令饿死无响应」（旧僵死重启是治标）
                from core import task_yield
                is_cmd = False
                _diag_cmd = ""
                _diag_t = time.monotonic()
                try:
                    if update is not None:
                        u = update.effective_message if hasattr(update, "effective_message") else None
                        if u is not None and getattr(u, "text", ""):
                            _txt0 = str(getattr(u, "text", ""))
                            if _txt0.startswith("/"):
                                is_cmd = True
                                # [FIX-20261024-A-08] 命令诊断日志降为 DEBUG，且只记命令名不含原文
                                _diag_cmd = _txt0.split(" ")[0].lstrip("/")[:24]
                                logger.debug(f"📥 命令进入: /{_diag_cmd}")
                            else:
                                # [FIX-20261024-A-08] 非命令文本消息不打原文（私聊可能含验证码），降 DEBUG
                                logger.debug(f"📨 文本消息到达分发层（type={getattr(getattr(u, 'chat', None), 'type', '?')}）")
                                # [FIX-20261024-A-07] 已删除一次性 dump handler 诊断探针块（原 L214-230）
                        if getattr(update, "callback_query", None) is not None:
                            is_cmd = True
                            _diag_cmd = "callback"
                            logger.debug("📥 回调进入: callback")
                except Exception as _e:
                    # 🚨 beta.1.41：诊断段不再静默吞错——暴露 update 处理层异常，避免"活性被刷新但日志全丢"
                    logger.warning(f"⚠️ process_update 诊断段异常（update 仍转交原生处理）: {type(_e).__name__}: {_e}")
                if is_cmd:
                    task_yield.set_command_active()
                    global _cmd_pending_monotonic
                    _cmd_pending_monotonic = time.monotonic()
                try:
                    return await _ORIG_PROCESS_UPDATE(self, update, *a, **kw)
                finally:
                    if is_cmd:
                        task_yield.clear_command_active()
                        _cmd_pending_monotonic = 0.0
                        # [FIX-20261024-A-08] 命令处理完成耗时日志降为 DEBUG
                        logger.debug(f"📤 命令处理完成: /{_diag_cmd} 耗时 {time.monotonic()-_diag_t:.1f}s")
            Application.process_update = _wrapped_process_update
        # 🚨 [FIX-20261026-B] 轮询活性心跳升级：hook ExtBot.get_updates，仅"记录成功返回（含空）"时间戳，
        #     作为轮询是否真正在应答的判据（TG 必回：有命令回列表、没命令回空；只有半死连接才啥都不回）。
        #     与历史 _wrapped_get_updates 不同：这里不改轮询逻辑、不干预 PTB network_retry_loop，只记账，安全。
        global _ORIG_GET_UPDATES, _bot_poll_ok
        if _ORIG_GET_UPDATES is None:
            _ORIG_GET_UPDATES = ExtBot.get_updates
            if not _bot_poll_ok:
                _bot_poll_ok = time.time()   # 启动即视为轮询起点，避免"从未成功过"时检测永不触发
            async def _wrapped_get_updates(self, *a, **kw):
                result = await _ORIG_GET_UPDATES(self, *a, **kw)
                global _bot_poll_ok
                _bot_poll_ok = time.time()   # 成功返回（无论空/有）→ 通道通，轮询活着
                return result
            ExtBot.get_updates = _wrapped_get_updates
        # [FIX-20261024-A-02] 已删除 ExtBot.get_updates monkey-patch（原 _wrapped_get_updates + _rebuild_poll_http）。
        # 恢复 ExtBot.get_updates 原样，轮询自愈完全交回 PTB 官方 network_retry_loop（max_retries=-1 无限重试）。
        
        # 2. 注入管理器和配置到全局 bot_data
        # 💡 这确保了 mtlogin.py 等插件可以通过 context.bot_data['manager'] 访问
        self.bot_app.bot_data['manager'] = self
        self.bot_app.bot_data['config'] = self.config
        
        # 3. 启动 MTProto 持久化引擎
        # 💡 关键修改：增加超时判断，防止连接 Telegram 服务器时死等
        self.mtproto_client = MTProtoClient(
            api_id=int(self.config.get("API_ID")),
            api_hash=self.config.get("API_HASH"),
            loop=self.loop,
            proxy=self.config.get("PROXY")
        )
        
        try:
            # 💡 暴力启动：如果 15 秒内连不上，说明网络环境极差，直接报错不卡死
            success = await asyncio.wait_for(self.mtproto_client.start(), timeout=15.0)
            if success:
                logger.info("✅ MTProto 持久化引擎已就绪")
            else:
                logger.error("⚠️ MTProto 启动异常，部分核心功能（如强制抓取）将受限")
        except asyncio.TimeoutError:
            logger.error("❌ MTProto 启动连接超时：请确认代理配置正确（PROXY=socks5://127.0.0.1:1080）")

        # 4. 扫描并注册插件 (传入 manager 实例供 register 函数使用)
        # 设置web_app对象（插件自己注册路由，不经过core层反向依赖）
        from core.web_server import app
        self.web_app = app
        load_plugins(self)
        # 4.5 挂载 Web 下载请求桥（core 系统层，独立于任何插件；网页下载链路自启）
        try:
            from core import web_bridge
            web_bridge.register(self)
        except Exception as e:
            logger.error(f"❌ Web 下载请求桥挂载失败: {e}") 
        
        # 5. 启动 Bot 轮询
        await self.bot_app.initialize()
        await self.bot_app.start()
        # 🚨 网络断连降噪：轮询错误传自定义 error_callback（网络类错误只提示一句"连接中断，
        # 正在自动重连"，不再打印整段 traceback 堆栈）；PTB 轮询循环自动无限重试，网络恢复即自动连接
        # 🚨 bootstrap_retries=3：启动时 bootstrap（删 webhook）失败后重试 3 次（共尝试 4 次，
        # 间隔 1.5s→2.25s→3.375s 递增），仍失败则抛错 → launcher 打印"系统运行崩溃"并停机退出
        # 🚨 beta.1.64【根治 get_updates 长轮询半死 409（2026-10-26 实测铁证）】：
        #   PTB 默认 get_updates 长轮询挂 20s+，经 clash 代理时连接易"半死"（挂起不返回）→
        #   PTB 重试新 get_updates → TG 见多个 get_updates 全报 409 Conflict → 命令被卡。
        #   设 timeout=10（get_updates 每 10s 返回一次），连接定期流转，杜绝半死与 409 竞争。
        # 🚨 beta.1.66【故障判定提速：单次询问 5s 必返回】（2026-10-26 用户拍板）
        #   timeout=10 → 5：get_updates 最长挂 5s 必返回一次（无论有无命令）；超过 5s 无返回 = 连接坏。
        #   "询问 5 秒没有就说明坏了"——由本 timeout 保证单次判定，配合下方僵死阈值 300s→30s 加速重建。
        await self.bot_app.updater.start_polling(
            timeout=5,
            error_callback=_on_polling_error,
            bootstrap_retries=3,
            allowed_updates=["message", "edited_message", "callback_query"],
        )
        logger.info("🤖 Bot 系统已完全启动，正在监听指令...")
        global _bot_start
        _bot_start = time.time()

        # 6. 启动网络状态监控（Bot 恢复探测 + MTProto 恢复检测，正常时零网络请求）
        self._monitor_stop = asyncio.Event()
        self._monitor_task = asyncio.create_task(self._network_monitor())
        logger.info("📡 网络状态监控已启动")

    async def stop_all(self) -> None:
        """安全停止所有服务，并销毁内存残留"""
        logger.info("🛑 正在执行系统停机清理...")
        
        # 1. 先执行所有停机回调（取消下载任务等）
        for cb in self.shutdown_callbacks:
            try:
                await cb()
            except Exception as e:
                logger.error(f"停机回调异常: {e}")
        
        if self.bot_app:
            try:
                # 💡 停止轮询并释放 Bot 资源
                if self.bot_app.updater.running:
                    await self.bot_app.updater.stop()
                await self.bot_app.stop()
                await self.bot_app.shutdown()
            except Exception as e:
                logger.error(f"Bot 关闭异常: {e}")
                
        if self.mtproto_client:
            try:
                # 💡 断开 MTProto TCP 连接
                await self.mtproto_client.stop()
            except Exception as e:
                logger.error(f"MTProto 断开异常: {e}")

        # 停止 MTProto 网络状态监控任务
        if self._monitor_task:
            self._monitor_stop.set()
            try:
                await asyncio.wait_for(self._monitor_task, timeout=5.0)
            except Exception:
                self._monitor_task.cancel()
            self._monitor_task = None

        # [FIX-20261209-A2] 停机时同步收掉单轮的监控步任务。
        #   原实现只取消 _monitor_task（主循环），_monitor_step_task 若正卡在 get_me/reconnect，
        #   会继续持有旧 client 引用跑下去（停机流程结束后还在动网）。
        _step_task = getattr(self, "_monitor_step_task", None)
        if _step_task is not None and not _step_task.done():
            _step_task.cancel()
            try:
                await asyncio.wait_for(_step_task, timeout=2.0)
            except BaseException:
                pass
        self._monitor_step_task = None
        
        # 💡 极致安全：强制清空内存引用，确保登录凭据不留痕迹
        self.bot_app = None
        self.mtproto_client = None

    async def _network_monitor(self) -> None:
        """后台监控网络状态（每 5 秒；beta.1.38：单轮监控步隔离+限时）。
        - 每轮把可能卡死的网络 await（get_me/aclose/reconnect/send_message）放入独立子任务，
          用 asyncio.wait(timeout=10) 限时：超时立即丢弃该子任务继续下一轮，
          根治『协程不响应取消→asyncio.timeout 失效→监控循环整环卡死→自愈无人兜底』（10-20 双容器实证）。
        - MTProto：is_connected() 为本地布尔标志（不触发网络请求），从断开→恢复只提示一次
        - Bot：仅在 _bot_network_down 为 True 时发 get_me() 探测（走代理），成功即提示恢复并复位
        正常状态下不发任何额外网络请求，零开销。"""
        while not self._monitor_stop.is_set():
            try:
                # [FIX-20261208-A2r] 按外部复核意见收敛：同一时刻只允许一个监控步。
                #   旧步没真正 done() 之前不新建，避免不响应取消时越堆越多孤儿 Task。
                _step = getattr(self, "_monitor_step_task", None)
                if _step is None or _step.done():
                    _step = asyncio.create_task(self._monitor_step())
                    self._monitor_step_task = _step
                _done, _pending = await asyncio.wait({_step}, timeout=10.0)
                if not _done:
                    _step.cancel()
                    _d2, _p2 = await asyncio.wait({_step}, timeout=2.0)
                    if _p2:
                        logger.warning("⚠️ 监控步超时且未响应取消：保留引用，该步结束前不再新建")
                    else:
                        logger.warning("⚠️ 监控步超时，已取消并回收")
                if _step.done():
                    try:
                        _step.exception()
                    except BaseException:
                        pass
                try:
                    await asyncio.wait_for(self._monitor_stop.wait(), timeout=5.0)
                except asyncio.TimeoutError:
                    pass
            except Exception as _e:
                # 🚨 beta.1.41：主循环整体防护——任何未预期异常都不能让监控协程静默死亡
                #   （10-21 实证：断网112次后命令链路断≥35分钟且自愈零动作，监控静默是重大嫌疑）
                logger.error(f"🚨 网络监控主循环异常（协程仍存活，下一轮继续）: {type(_e).__name__}: {_e}")
                try:
                    await asyncio.wait_for(self._monitor_stop.wait(), timeout=5.0)
                except asyncio.TimeoutError:
                    pass

    async def _monitor_step(self) -> None:
        """单轮监控步：MTProto/Bot 恢复检测（由 _network_monitor 隔离限时执行）"""
        # [FIX-20261024-A-01] global 声明精简：移除已删除的 _bot_last_poll/_last_poll_restart/
        # _dead_since/_down_start_mono/_last_forced_rebuild_mono，仅保留仍使用的告警相关变量
        global _bot_network_down, _bot_fail_streak, _bot_start, _bot_last_update
        global _cmd_pending_monotonic
        try:
            # MTProto 恢复检测（本地标志，无网络请求）
            if self.mtproto_client:
                connected = self.mtproto_client.client.is_connected()
                if getattr(self, '_mt_was_connected', None) is None:
                    self._mt_was_connected = connected  # 首次采样，只记录不提示
                elif connected and not self._mt_was_connected:
                    logger.info("✅ MTProto 网络已恢复")
                self._mt_was_connected = connected
                # 🚨 断连自动恢复：Telethon 自动重连达上限会停止，必须手动重建才能回来
                if not connected:
                    now = time.monotonic()
                    if now - self._last_mt_reconnect >= 30:
                        self._last_mt_reconnect = now
                        ok = await self.mtproto_client.reconnect(timeout=15.0)
                        if ok:
                            logger.info("✅ MTProto 自动重连成功（网络恢复）")
                            self._mt_was_connected = True
                        else:
                            logger.warning("⚠️ MTProto 自动重连失败（代理/网络未恢复），30 秒后再试")
            # Bot 恢复检测：仅当断连标志为 True 时探测（get_me 走代理，成功即恢复）
            # [FIX-20261024-A-01] 已按红线拆除主动重建轮询机制：断连探测只保留告警与标志复位，
            # 不再调用 _force_rebuild_poll / _rebuild_poll_http / _verify_poll_recovery，
            # 轮询自愈交回 PTB 官方 network_retry_loop（max_retries=-1 无限重试）。
            if _bot_network_down:
                _recovered = False
                try:
                    await asyncio.wait_for(self.bot_app.bot.get_me(), timeout=6.0)
                    _recovered = True
                except asyncio.TimeoutError:
                    logger.warning("⚠️ 网络恢复探测 get_me 超时（PTB 原生重试将继续）")
                    _bot_fail_streak += 1
                except Exception as _e:  # [FIX-20261024-A-20] 补 DEBUG 日志（原裸 except 吞异常）
                    logger.debug("网络恢复探测 get_me 异常: %s", _e)
                    _bot_fail_streak += 1
                if _recovered:
                    _bot_network_down = False
                    if _bot_fail_streak >= 3:
                        logger.warning(f"✅ 网络已恢复（中断 {_bot_fail_streak} 次后恢复），PTB 轮询将自动重连...")
                    else:
                        logger.info("✅ 网络已恢复，PTB 轮询将自动重连...")
                    _bot_fail_streak = 0
                    # [方案C-20261025] 网络恢复后主动 stop→start 重建 PTB 轮询一次（30s 节流防抖）。
                    # 根因：PTB 原生 network_retry_loop 在代理环境下不可靠——19:23 网络恢复但命令链路
                    # 未恢复，直至手动重启容器才恢复。网络恢复即重建，从 Telegram 重新拉取（含积压 pending）。
                    # 用独立子任务执行，不阻塞监控主循环；30s 节流避免断连抖动时重复重建。
                    # 说明：此做法每次网络恢复后仅重建一次，非循环，与历史"无条件循环 stop→start"（beta.1.19/1.31）
                    # 制造 poll 池死循环的场景不同——重建是离散的、节流的、一次性自愈动作。
                    if time.monotonic() - self._last_poll_rebuild >= 30:
                        self._last_poll_rebuild = time.monotonic()
                        asyncio.create_task(self._force_rebuild_poll())
                else:
                    # [FIX-20261024-A-01] 断连持续未恢复：仅告警，不再无条件重建轮询池
                    logger.warning("⚠️ Bot API 持续断连中（PTB 原生 network_retry_loop 将自动重试，无需手动干预）")
                    # 🚨 [FIX-20261123] 补"失败累积即重建"，根治"探测永不成功 → 永不重建"死锁。
                    #   实测（2026-11-23 群晖）：clash/tunnel 容器重启把 bot→openbot-clash:7897 的在建连接
                    #   RST 后，get_me 持续超时 15min+，上面的 _recovered 分支永远不触发 → 命令通道彻底死掉，
                    #   只能手动重启容器（与 beta.1.70 想解决的"要常常重启"同源）。
                    #   故失败累积到阈值即无条件重建一次：_force_rebuild_poll 会先 shutdown/initialize 底层
                    #   HTTPX 连接池（丢弃 keep-alive 死连接）再 stop→start，正是丢掉 RST 残留连接的关键。
                    #   60s 节流防抖动期重建风暴；重建后计数归零，若仍未恢复则下一轮重新累计。
                    if (_bot_fail_streak >= _BOT_FAIL_REBUILD_THRESHOLD
                            and time.monotonic() - self._last_poll_rebuild >= 60):
                        self._last_poll_rebuild = time.monotonic()
                        logger.warning(
                            f"🚨 连续 {_bot_fail_streak} 次 get_me 探测失败（网络已恢复但连接池仍假死）"
                            f"→ 不依赖探测成功，直接强制重建 PTB 轮询与底层连接池")
                        asyncio.create_task(self._force_rebuild_poll())
                        _bot_fail_streak = 0
            # 🚨 [FIX-20261026-B] 轮询活性心跳（升级判据）：不再用"有无 update 进入"，改用"get_updates 是否成功返回（含空）"。
            #    TG getUpdates 必回：有命令回列表、没命令长轮询超时后回空；只有半死连接才挂起啥都不回。
            #    故用 _bot_poll_ok（每次 get_updates 成功返回刷新）：超 X s 无任何返回 + get_me 网络正常 → 判定僵死重建；
            #    正常静默（无人发消息）时 get_updates 仍周期返回空 → 不误判。
            #   beta.1.66（用户拍板）：timeout=5 后正常每 5s 必返回一次刷新 _bot_poll_ok；30s 无返回 = 连续 6 次询问失败
            #   （且 get_me 网络正常）→ 判定轮询僵死并强制重建，故障发现从 300s 缩短到 30s。
            global _bot_poll_ok, _poll_grace_logged
            _uptime = time.time() - _PROCESS_START
            if not _bot_network_down and _bot_poll_ok and _uptime < _POLL_ACTIVITY_GRACE_SECONDS:
                # [FIX-20261214-G] 启动宽限期内不做活性判定（详见模块顶部常量注释）
                if not _poll_grace_logged:
                    _poll_grace_logged = True
                    logger.info(
                        f"⏳ 启动宽限期生效：前 {_POLL_ACTIVITY_GRACE_SECONDS:.0f} 秒跳过轮询活性判定"
                        f"（当前 {_uptime:.0f}s，避免重启期假僵死误触发重建）")
            elif not _bot_network_down and _bot_poll_ok:
                _idle = time.time() - _bot_poll_ok
                if _idle > 30:
                    _net_ok = False
                    try:
                        await asyncio.wait_for(self.bot_app.bot.get_me(), timeout=6.0)
                        _net_ok = True
                    except Exception:
                        pass
                    if _net_ok:
                        logger.warning(f"⚠️ 轮询活性心跳超时（{_idle:.0f}s 无 get_updates 返回，网络正常）→ 强制重建 PTB 轮询")
                        if time.monotonic() - self._last_poll_rebuild >= 30:
                            self._last_poll_rebuild = time.monotonic()
                            asyncio.create_task(self._force_rebuild_poll())
                    else:
                        logger.warning("⚠️ 轮询活性心跳超时且网络探测失败（PTB 原生重试将继续）")
            # 🚨 命令处理卡死检测（仅网络正常时）：有命令已进入系统但超过 120s 未处理完成 → 只告警复位
            global _cmd_pending_monotonic
            if _cmd_pending_monotonic and not _bot_network_down:
                if time.monotonic() - _cmd_pending_monotonic > 120:
                    logger.error(
                        "⚠️ 命令处理疑似卡死：有命令进入超过 120s 未处理完成"
                        "（请查看最近的 DEBUG 诊断日志定位该命令 handler）")
                    _cmd_pending_monotonic = 0.0
            # [FIX-20261024-A-01] 已删除"轮询僵死≥5分钟强制重建"检测块（原依赖 _bot_last_poll /
            # _dead_since / _last_poll_restart，随 _wrapped_get_updates 拆除后该变量不再被刷新，
            # 检测已失效且其触发的重建调用已被红线移除）。轮询活性完全由 PTB 官方 network_retry_loop 负责。
        except (TimeoutError, asyncio.TimeoutError):
            logger.warning("⚠️ 网络监控步超时（某监控 await 挂起>6s），本轮自愈步终止")
        except Exception as _e:
            logger.warning(f"⚠️ 网络监控步异常（本轮已隔离，下一轮继续）: {type(_e).__name__}: {_e}")

    # [方案C-20261025] 重新实现"网络恢复后强制重建 PTB 轮询"（stop→start）。
    # 背景：2026-10-25 19:23 网络恢复后 PTB 原生 network_retry_loop 未真正重建轮询，
    # 命令链路静默断裂（主进程/定时自检正常但私聊命令进不了 handler），直至手动重启容器才恢复。
    # 历史曾实现过 _force_rebuild_poll 后被红线拆除、改为信任 PTB 原生重试；实测证明不可靠。
    # 现按用户拍板（方案C）重新加回：网络恢复探测成功后强制 stop→start 重建轮询，秒级自愈。
    # 用独立子任务执行 + 30s 节流，避免阻塞监控主循环与抖动重复重建。
    async def _rebuild_http_transport(self) -> None:
        """关闭并重建底层 HTTPX 连接池（丢弃网络抖动留下的 keep-alive 死连接）。

        🚨 beta.1.70【根治断网恢复后轮询僵死（2026-10-29 实测铁证）】：
        此前 poll/业务池开了 keep-alive（32/256 连接复用，见 start_all），断网后被 clash 空闲关闭的
        "半死连接"仍留在池里、被 get_updates 逐个占用 → 池逐渐全部占死 → 新 get_updates 拿不到连接
        （pool_timeout 超时抛 TimeoutError）→ read_timeout 到不了底层 → 轮询僵死超 3h（活性心跳刷到
        11788s、强制重建持续 TimeoutError 失败）。
        而此前的 stop→start 重建是在同一个 Application 上、**不重建底层连接池** → 新轮询仍复用坏死池
        → 救不回，只能重启容器（重启=重建整个连接池）。这就是"要常常重启"的根因。
        本方法用 PTB HTTPXRequest 的 shutdown()（aclose 释放全部连接，卡在死连接上的 get_updates
        协程随之抛错退出）→ initialize()（用保留的 _client_kwargs 重新 _build_client 建全新连接池），
        从根上换掉坏死连接 → 重建后 get_updates 走全新连接 → 真正自愈，无需重启容器。
        """
        bot = getattr(self.bot_app, 'bot', None)
        if bot is None:
            return
        _r = getattr(bot, '_request', None)   # PTB22.5: (biz_request, get_updates_request)
        reqs = []
        if isinstance(_r, (tuple, list)):
            reqs = [x for x in _r if x is not None]
        elif _r is not None:
            reqs = [_r]
        if not reqs:
            return
        rebuilt = 0
        for req in reqs:
            if not hasattr(req, 'shutdown') or not hasattr(req, 'initialize'):
                continue
            try:
                # 1) 关闭当前连接池：释放全部连接，卡在死连接上的协程随之抛错退出
                await asyncio.wait_for(req.shutdown(), timeout=8.0)
            except Exception as _e:
                logger.warning(f"⚠️ 底层连接池 shutdown 异常: {type(_e).__name__}: {_e}")
            try:
                # 2) 重建全新连接池：initialize 用保留的 _client_kwargs 重新 _build_client
                await asyncio.wait_for(req.initialize(), timeout=25.0)
                rebuilt += 1
            except Exception as _e:
                logger.warning(f"⚠️ 底层连接池 initialize 异常: {type(_e).__name__}: {_e}")
        if rebuilt:
            logger.info(f"🔄 底层 HTTP 连接池已重建（丢弃 keep-alive 死连接，共 {rebuilt} 个 request）")

    async def _force_rebuild_poll(self) -> None:
        """强制重建 PTB 轮询（[FIX-20261201-E] 加互斥 + 失败重试 + 成功后刷新心跳）。

        历史问题（beta.1.78 及以前）：
        1. 无互斥：三个触发点各自 create_task，重建最长 43s、监控 5s 一轮 → 并发重建 → 409 轮询冲突；
        2. stop 成功但 start 超时只打一条 error 就结束 → 轮询停着无人拉起，进程活着但命令收不到（假死）；
        3. 重建成功后不刷新 _bot_poll_ok → 下一轮仍判"心跳超时"，反复重建。
        现行为：已有重建在跑则直接跳过；失败最多重试 3 次（间隔 5s）；成功后立刻刷新心跳。
        """
        global _bot_poll_ok
        if _REBUILD_LOCK.locked():
            logger.info("🔄 已有轮询重建在进行，本次触发跳过（防并发重建导致 409）")
            return
        async with _REBUILD_LOCK:
            for _attempt in range(1, 4):
                try:
                    await self._rebuild_poll_once()
                    _bot_poll_ok = time.time()   # 重建即视为通道通，避免下一轮立刻重复触发
                    return
                except Exception as _e:
                    logger.error(
                        f"⚠️ 强制重建 PTB 轮询失败（第 {_attempt}/3 次）: {type(_e).__name__}: {_e}")
                    if _attempt < 3:
                        await asyncio.sleep(5)
            logger.error(
                "🚨 连续 3 次重建 PTB 轮询失败，命令链路可能中断；"
                "心跳保持过期，下一轮自愈（30s 节流）会继续重试")

    async def _rebuild_poll_once(self) -> None:
        """单次重建：先换底层连接池，再 stop→start 轮询（供 _force_rebuild_poll 重试调用）"""
        if self.bot_app is None or self.bot_app.updater is None:
            return
        updater = self.bot_app.updater
        # 🚨 beta.1.70【根治断网恢复后轮询僵死】：先重建底层 HTTPX 连接池（丢弃 keep-alive 死连接，
        #    让卡在死连接上的旧 get_updates 协程抛错退出）→ 再 stop 不超时 → start 用全新连接池，
        #    → 真正自愈，无需重启容器。
        await self._rebuild_http_transport()
        # 若当前仍在轮询中，先停止
        if getattr(updater, 'running', False):
            await asyncio.wait_for(updater.stop(), timeout=15.0)
        # 重新启动轮询（复用启动时参数，保留 pending updates 不丢）
        await asyncio.wait_for(
            updater.start_polling(
                timeout=5,
                error_callback=_on_polling_error,
                bootstrap_retries=3,
                allowed_updates=["message", "edited_message", "callback_query"],
            ),
            timeout=20.0,
        )
        logger.info("🔄 PTB 轮询已强制重建（连接池已重建，丢弃死连接），命令链路已重新建立")

    @property
    def bot(self):
        """快捷访问底层的 Bot 对象"""
        return self.bot_app.bot if self.bot_app else None
