#openbot/core/runtime_state.py
"""
跨热重载共享的运行时状态登记表（core 不参与热重载，所以这里的对象活过 /reload_plugins）。

背景（2026-12-14）：插件里的模块级变量（如 gm 的 _DELALL_STATE = {}）在 importlib.reload
时会重新执行赋值，新模块拿到一个全新空字典；正在跑的长任务仍持有旧字典继续干活，
而 /delall_stop 读的是新空字典 → 回"当前没有正在执行"。

用法：把状态放进这里，插件每次 reload 只重新取一次引用，对象本身不变。
    from core.runtime_state import get_state
    _DELALL_STATE = get_state("gm:delall")

注意：本模块只解决"重载后共享可见性"，不负责人为并发安全；需要时由使用方自己加锁/事件。
"""
import logging
from typing import Any, Dict

logger = logging.getLogger(__name__)

_STATES: Dict[str, Any] = {}


def get_state(name: str, factory=dict) -> Any:
    """取（或首次创建）名为 name 的共享状态对象；同一 name 永远返回同一个对象。"""
    if name not in _STATES:
        _STATES[name] = factory()
        logger.debug(f"🧩 运行时状态已创建：{name}")
    return _STATES[name]


def peek_state(name: str, default=None):
    """只读探测：不存在时返回 default，不创建。"""
    return _STATES.get(name, default)


def drop_state(name: str):
    """移除登记（慎用：会让正在跑的旧任务失去共享对象）。"""
    _STATES.pop(name, None)
