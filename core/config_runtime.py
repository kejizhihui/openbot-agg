# -*- coding: utf-8 -*-
"""配置热更新：保存配置后把新值刷进 os.environ、manager 内存快照、各模块的模块级常量。

背景：os.environ 只在进程启动时由 ConfigStore.apply_environ() 注入一次，
      保存配置后不刷新 → 运行时永远读到旧值，只能靠重启。
做法：保存成功后调用 refresh_all()：
      1. 重新 apply_environ()
      2. 把合并后的值写回 manager.config（用 manager.config.get 读的模块立刻生效）
      3. 依次调用各模块注册的 _refresh_from_env()（把启动时算好的模块级常量重算）
"""
import logging
from typing import Callable, List

logger = logging.getLogger(__name__)

_REFRESHERS: List[Callable[[], None]] = []


def register_refresher(fn: Callable[[], None]) -> None:
    """模块注册自己的重算函数；同模块同名只保留最新一个（热重载安全）。"""
    key = (getattr(fn, "__module__", ""), getattr(fn, "__name__", ""))
    _REFRESHERS[:] = [f for f in _REFRESHERS
                      if (getattr(f, "__module__", ""), getattr(f, "__name__", "")) != key]
    _REFRESHERS.append(fn)


def refresh_all(reason: str = "") -> dict:
    """热更新入口：返回刷新后的完整生效值。失败不抛异常（保存不应因刷新失败而报错）。"""
    from core.config_store import ConfigStore
    store = ConfigStore()
    merged = store.read_merged()
    try:
        store.apply_environ()
    except Exception as e:
        logger.warning("配置热更新：apply_environ 失败: %s", e)
    try:
        from core.context import get_manager
        mgr = get_manager()
        if mgr is not None:
            mgr.config = dict(merged)
    except Exception as e:
        logger.warning("配置热更新：刷新 manager.config 失败: %s", e)
    ok, fail = 0, []
    for fn in list(_REFRESHERS):
        try:
            fn()
            ok += 1
        except Exception as e:
            fail.append("%s.%s: %s" % (getattr(fn, "__module__", "?"), getattr(fn, "__name__", "?"), e))
    logger.info("🔥 配置热更新%s：环境变量已刷新，重算 %d 个模块%s",
                ("（%s）" % reason) if reason else "", ok,
                ("，失败 %d：%s" % (len(fail), "；".join(fail[:3]))) if fail else "")
    return merged
