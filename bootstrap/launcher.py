#openbot\bootstrap\launcher.py
import os
import asyncio
import logging
import sys
from telethon import functions
from core.config_manager import ConfigManager
from core.validator import ConfigValidator
from core.client_manager import ClientManager
from core.logger import setup_logger
from core.command_registry import sync_command_menu
from core.singleton import acquire as singleton_acquire
from core.singleton import release as singleton_release

logger = logging.getLogger(__name__)

if sys.platform == 'win32':
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

def _install_signal_handlers(loop):
    """[FIX-20261212-R3] 注册 SIGTERM/SIGINT：docker stop 发的是 SIGTERM，
    原来全树没有 signal/atexit，Python 默认直接终止进程 →
    下面的 finally（stop_all / proxy stop / singleton release）一条都不执行，
    内置 mihomo 子进程会变孤儿、WAL 不 checkpoint、下载任务收尾全跳过。
    这里只做"优雅地把 loop 停下来"，真正的清理由现有 finally 完成。"""
    import signal

    def _on_signal(signum, _frame):
        logger.info(f"🛑 收到信号 {signum}，准备安全退出...")
        try:
            loop.call_soon_threadsafe(loop.stop)
        except Exception:
            pass

    for _sig in (signal.SIGTERM, signal.SIGINT):
        try:
            signal.signal(_sig, _on_signal)
        except (ValueError, OSError):
            # 非主线程 / 平台不支持时忽略，不影响正常启动
            pass


async def show_status_summary(manager):
    """打印启动后的汇总信息"""
    logger.info("\n📌 OpenBot 启动状态汇总")
    try:
        me = await manager.bot_app.bot.get_me()
        logger.info(f"Bot 状态：已连接 (@{me.username})")
        
        if manager.mtproto_client and manager.mtproto_client.client:
            try:
                await manager.mtproto_client.client(functions.updates.GetStateRequest())
            except Exception:
                pass
            is_auth = await manager.mtproto_client.is_authorized()
            status = "已登录" if is_auth else "未授权 (需 /mtlogin)"
            logger.info(f"MTProto 状态：{status}")
            # 写入系统状态表，供 Web 页面提示登录状态（core 统一管理，不依赖 gfiles）
            try:
                from core.database import set_system_status
                set_system_status("mtproto_status", "logged_in" if is_auth else "not_logged_in")
            except Exception:
                pass
        else:
            logger.info("MTProto 状态：未初始化")
    except Exception as e:
        logger.warning(f"⚠️ 状态汇总读取部分受阻: {e}")

def run_bot():
    # ♻️ [2026-12-08] 重置标记优先处理：必须赶在任何数据库连接/后台线程建立之前，
    #    否则删库后模块会新建空库 → no such table，bot 半瘫。
    #    执行完会清空 logs，所以放在 setup_logger() 之前。
    try:
        from core.reset_worker import apply_pending_reset
        apply_pending_reset()
    except Exception as e:
        print("❌ 启动前重置清理异常: %s" % e, file=sys.stderr, flush=True)
    setup_logger()
    # 🚨 单实例保护：已有 main.py 实例在运行则直接拒绝启动，避免双实例抢同一
    #    bot token 导致 getUpdates Conflict / 数据库争抢 locked
    if not singleton_acquire():
        logger.error("❌ 检测到已有 OpenBot 实例在运行（单实例锁被占用），本实例拒绝启动。请先关闭已运行的 main.py 再试。")
        return
    config = ConfigManager()

    # [2026-12-30] 配置改为 config.json + 网页：必填项缺失时进 SETUP 网页配置模式
    #   —— 只起 Web（/setup 向导），不连 bot、不起隧道、不退进程；
    #   —— 页面保存后由 /api/setup/save 触发 os.execv 进程自重启，自动进 NORMAL；
    #   —— 绝不 reset 配置、不清数据（老 .env 已由 ConfigManager 一次性迁移）。
    try:
        _missing = ConfigValidator(config).missing_critical()
    except Exception as e:
        _missing = []
        logger.warning(f"⚠️ 必填项检查异常（按已配置继续）: {e}")
    # bootstrap.done=false 也算"要进 SETUP"：用户主动点"重新进入 SETUP"、
    # 或上次配置格式错误被重置，都是这个标记；值本身不动。
    try:
        from core.config_store import ConfigStore as _CS
        _setup_forced = not _CS().is_bootstrap_done()
    except Exception:
        _setup_forced = False
    if _missing or _setup_forced:
        if _missing:
            logger.warning("⚠️ 必要配置缺失：%s → 进入 SETUP 网页配置模式", ", ".join(_missing))
        else:
            logger.warning("⚠️ bootstrap.done=false → 进入 SETUP 网页配置模式（现有值保留）")
        try:
            from bootstrap.web_server import start_setup_web
            start_setup_web()
            logger.warning("🌐 SETUP 已就绪：浏览器打开 http://<本机IP>:7777/setup 完成配置（保存后自动重启）")
        except Exception as e:
            logger.error(f"❌ SETUP Web 服务启动失败，无法网页配置: {e}")
            return
        import time as _time
        try:
            while True:
                _time.sleep(1)
        except KeyboardInterrupt:
            logger.warning("🛑 SETUP 模式收到停止信号，退出")
            return

    # 🌐 可选：启动Web服务 + Cloudflare隧道（由配置项 WEB_ENABLED 控制）
    if (config.get("WEB_ENABLED", "true") or "true").lower() == "true":
        try:
            from bootstrap.web_server import start_web_with_tunnel
            start_web_with_tunnel()
            logger.info("✅ Web服务 + 隧道 已在后台启动")
        except Exception as e:
            logger.warning(f"⚠️ Web服务启动失败（不影响bot运行）: {e}")
    else:
        logger.info("ℹ️ WEB_ENABLED=false，跳过Web服务启动")

    # ★ [20261231] 启动时补一次配置重算（放在 Web 起来之后：此时 features / 下载引擎
    #   都已经 import 完、各自的 _refresh_from_env 也都注册好了）。
    #   坑：download_engine 这类模块的 `X = int(os.getenv("X", 默认))` 在 import 阶段
    #   就已经算死，而落库配置要等 ConfigManager() 里的 apply_environ() 才注入
    #   os.environ（更晚）→「网页改完保存时热生效，一重启又退回 .env / 默认值」。
    try:
        from core.config_runtime import refresh_all as _cfg_refresh_all
        _cfg_refresh_all("启动")
    except Exception as _e:
        logger.warning(f"⚠️ 启动配置重算失败（按 import 阶段的值继续）: {_e}")

    # [FIX-20261209-A4] 内置代理不再在这里启动：原实现先 start 再校验，校验失败直接 return，
    #   后面的 finally（含 proxy stop）永远走不到 → mihomo 子进程留在容器里。
    #   现在挪到校验通过之后、且放进下面的 try 内，确保 finally 一定收尾。
    validator = ConfigValidator(config)
    ok, errors = validator.validate_all()
    if not ok:
        # [2026-12-30] 配置格式错误：不再用模板覆盖配置（会丢 token），改为进 SETUP 网页修正
        detail = '；'.join('{}: {}'.format(e.get('key', '?'), e.get('reason', '')) for e in errors)
        logger.error('❌ 配置错误: ' + detail)
        if config.reset_to_template():
            logger.error('已把 bootstrap 标记为未完成（配置值全部保留），重启后进 SETUP 网页修正，或直接打开 /setup')
        return

    # Python 3.10+ 主线程无运行 loop 时 get_event_loop() 会触发 DeprecationWarning，
    # 直接显式创建事件循环更规范，避免告警噪音
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    # [FIX-20261212-R3] 先装信号处理，再拉组件；晚了会漏掉启动期间的 stop 信号
    _install_signal_handlers(loop)
    
    # 注入全局manager到core.context，所有插件从这里获取（不再跨插件import）
    from core.context import setup as _ctx_setup
    _ctx_setup(None)

    manager = None  # [FIX-20261024-A-04] manager 移入重试循环，每次重试新建实例

    try:
        # [2026-12-30] 内置 mihomo/订阅已下线，代理统一走外部容器（PROXY）或直连；
        #   proxy_manager.start() 现在是空实现，只为兼容旧调用保留
        from core import proxy_manager
        proxy_manager.start()

        # 1. 启动所有组件 (此处内部会完成所有插件的 register_handler 动作)
        MAX_START_RETRY = int(os.getenv("START_MAX_RETRY", "5"))
        for _attempt in range(1, MAX_START_RETRY + 1):
            try:
                # [FIX-20261024-A-04] 每次重试新建 ClientManager：若失败发生在 initialize 之后，
                # 复用同一实例会对已初始化的 Application 再次 start → PTB 抛 already started
                manager = ClientManager(config, loop)
                _ctx_setup(manager)
                loop.run_until_complete(manager.start_all())
                break
            except Exception as e:
                if _attempt >= MAX_START_RETRY:
                    raise
                logger.warning(f"⚠️ 组件启动失败（第 {_attempt}/{MAX_START_RETRY} 次）：{e}，5 秒后自动重试...")
                try:
                    if manager:
                        loop.run_until_complete(manager.stop_all())
                except Exception:
                    pass
                manager = None
                loop.run_until_complete(asyncio.sleep(5))
        
        # 2. --- 【核心注入：无效命令兜底】 ---
        # ① 注册进"系统级持久列表"(SYSTEM_HANDLERS)：clear_handlers 不会清除它，
        #    热重载(load_plugins) 重挂时会与插件 handler 一起重新挂载，兜底跨 reload 不丢失。
        # ② 同时手动 add_handler 挂到 app：因为 start_all() 已完成首次挂载，
        #    此处必须显式挂载，否则首次启动兜底不生效。
        # ✅ 命令兜底统一由 core.command_registry.register_command_fallback() 负责
        # （挂命令组 -1 末尾，只有 CommandHandler 未命中的未知命令才提示，私聊才回复）。
        # 此处不再注册 launcher 的 group=0 兜底：filters.COMMAND 匹配所有命令，挂在 group=0
        # 会在每个命令（含有效命令）处理后都追加一条"❌ 未知指令"，造成重复提示。

        # 2.5 同步命令菜单（所有插件注册完成后，从各 help.txt 生成 Telegram 命令菜单）
        try:
            loop.run_until_complete(sync_command_menu(manager.bot_app))
        except Exception as e:
            logger.warning(f"⚠️ 命令菜单同步失败: {e}")

        # 3. 显示汇总并运行
        loop.run_until_complete(show_status_summary(manager))

        # [FIX-20261212-R6] 启动后后台对一次账：已完成记录 vs 磁盘文件、孤儿 .temp/.partN
        try:
            from core.reconcile import startup_reconcile
            loop.create_task(startup_reconcile())
        except Exception as e:
            logger.warning(f"⚠️ 启动对账任务创建失败（不影响运行）: {e}")
        
        logger.info("\n🚀 OpenBot 运行中... (按 Ctrl+C 退出)")
        loop.run_forever()

    except (KeyboardInterrupt, SystemExit):
        logger.info("\n🛑 接收到停止信号，准备安全退出...")
    except Exception as e:
        logger.error(f"\n❌ 系统运行崩溃: {e}", exc_info=True)
    finally:
        if manager:
            try:
                loop.run_until_complete(manager.stop_all())
            except Exception:
                pass
        # [FIX-20261212-R3] 收尾时把两个库的 WAL 落回主文件再退出，
        #   避免 docker stop 后留下大体积 -wal 文件、下次启动要重放。
        try:
            import sqlite3 as _sq
            from core.database import DB_PATH as _dp, LOOK_DB_PATH as _lp
            for _p in (_dp, _lp):
                try:
                    _c = _sq.connect(_p, timeout=5)
                    try:
                        _c.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                    finally:
                        _c.close()
                except Exception as _ce:
                    logger.debug(f"WAL checkpoint 跳过 {_p}: {_ce}")
        except Exception:
            pass
        # [FIX-20261024-B-19] launcher finally 补调 proxy_manager.stop()，关闭 mihomo 进程
        try:
            from core.proxy_manager import stop as _proxy_stop
            _proxy_stop()
        except Exception:
            pass

        # 释放单实例锁（进程崩溃时 OS 也会自动释放）
        singleton_release()

        try:
            loop.run_until_complete(loop.shutdown_asyncgens())
        finally:
            loop.close()
            # [FIX-20261024-A-16] 改 logger.info，不再 print+手搓 ANSI 色
            logger.info("👋 程序已完全安全退出")