# -*- coding: utf-8 -*-
"""core层全局上下文：存主进程manager引用，供所有插件使用。

所有插件都从这里获取manager，不再各自import其他插件的context。
插件之间通过core层的钩子机制解耦：每个插件注册自己的drain函数到core，core统一调度。
"""
import os
import asyncio
import logging

logger = logging.getLogger(__name__)

_manager = None
_loop = None
_drain_hooks = []  # 所有插件的drain函数列表
DRAIN_HOOK_TIMEOUT = int(os.getenv("DRAIN_HOOK_TIMEOUT", "120"))


def setup(manager):
    """启动时由launcher注入主进程manager。"""
    global _manager, _loop
    _manager = manager
    _loop = getattr(manager, "loop", None) or asyncio.get_event_loop()


def get_manager():
    """获取主进程manager（含loop / mtproto_client / bot_app）。"""
    return _manager


def register_drain_hook(func):
    """插件注册自己的drain函数到core层，core统一调度。
    func签名: async def drain(manager) -> None

    [FIX-20261212-R6] 热重载按"模块名+函数名"替换旧钩子：
      模块被 importlib.reload 后函数对象是新的，原来用 `func not in _drain_hooks` 判断，
      旧钩子永远留着、新钩子再加一条 → 每 reload 多一份 drain，请求被重复消费。
    """
    key = (getattr(func, "__module__", ""), getattr(func, "__name__", ""))
    _drain_hooks[:] = [
        h for h in _drain_hooks
        if (getattr(h, "__module__", ""), getattr(h, "__name__", "")) != key
    ]
    _drain_hooks.append(func)


def trigger():
    """有请求需要处理时调用，core统一调度所有插件的drain函数。"""
    if _loop is None:
        return
    try:
        asyncio.run_coroutine_threadsafe(_run_all_drains(), _loop)
    except Exception as _e:
        # [FIX-20261024-A-13] 不再静默吞异常，至少 warning 一句
        logger.warning(f"trigger drain 异常: {type(_e).__name__}: {_e}")


async def _run_all_drains():
    """在主事件循环上调用所有插件的drain函数。"""
    mgr = _manager
    if not mgr:
        return
    for hook in _drain_hooks:
        try:
            # [FIX-20261201-P1-3] 单个钩子最多 120 秒：旧实现串行 await 且无超时，
            # 任一钩子卡住（如 MTProto 被限流后请求悬空）就把整条 drain 链永久挂死，
            # 之后所有"写入即触发"的请求都不再被消费，只能重启容器。
            await asyncio.wait_for(hook(mgr), timeout=DRAIN_HOOK_TIMEOUT)
        except asyncio.TimeoutError:
            logger.warning(f"drain hook {getattr(hook, '__name__', hook)} 超时({DRAIN_HOOK_TIMEOUT}s)，跳过本轮")
        except Exception as _e:
            # [FIX-20261024-A-13] 不再静默吞异常
            logger.warning(f"drain hook {getattr(hook, '__name__', hook)} 异常: {type(_e).__name__}: {_e}")


# ---- 配置热更新（保存后由 core.config_runtime 调用）----
def _refresh_from_env():
    """重算本模块的模块级常量（保存配置后由 core.config_runtime 调用）"""
    global DRAIN_HOOK_TIMEOUT
    DRAIN_HOOK_TIMEOUT = int(os.getenv("DRAIN_HOOK_TIMEOUT", "120"))

try:
    from core.config_runtime import register_refresher as _reg_cfg_rt
    _reg_cfg_rt(_refresh_from_env)
except Exception:  # pragma: no cover
    pass
