# -*- coding: utf-8 -*-
"""
【core 热重载登记表】把"插件注册时留下的东西"登记起来，reload 前统一清理。

背景：
  原 /reload_plugins 只做两件事——清空 handler 账本、重挂 PTB handler。
  但插件在 register() 里还会留下别的东西：
    ① 后台 asyncio 循环（消费队列 / 巡检 / 续跑），旧循环不会被停，新代码永远不生效；
    ② web 路由（@app.get/@app.post 是即时注册），旧路由留在 app.router.routes 里，
       路由表越 reload 越大，且请求永远命中旧闭包；
    ③ 模块级"已注册"开关（如 gfiles 的 _ROUTES_REGISTERED），会挡住重新注册。
  本模块负责登记/清理这三类残留；core 模块不会被热重载，登记表跨 reload 存活。

边界：
  - 只处理"插件自己登记的东西"，不碰台 bot_app 的 PTB handler 账本（那由 command_registry 管）。
  - 取消后台任务可能让正在处理的一条 web 请求停在 RUNNING，由 web_bridge 的
    超时回收（REQ_STALE_SECONDS）兜底，不会永久假卡。
"""

import asyncio
import logging
import sys

logger = logging.getLogger(__name__)

# 用 globals() 检查保留状态（core 不热重载，这里只是防御性写法，和项目其它 core 模块一致）
if "_RELOAD_TASKS" not in globals():
    _RELOAD_TASKS = {}      # key -> [asyncio.Task]
if "_RELOAD_ROUTES" not in globals():
    _RELOAD_ROUTES = {}     # key -> [route 对象]
if "_RELOAD_HOOKS" not in globals():
    _RELOAD_HOOKS = {}      # key -> [callable]


# ===================== 后台任务 =====================
def register_task(key, task):
    """登记插件启动的后台任务（key 用模块名，如 features.devverify.plugin）。"""
    if not key or task is None:
        return task
    bucket = [t for t in _RELOAD_TASKS.get(key, []) if not t.done()]
    if task not in bucket:
        bucket.append(task)
    _RELOAD_TASKS[key] = bucket
    return task


def cancel_tasks(key=None):
    """取消登记过的后台任务；key=None 表示全部。返回取消数量。"""
    keys = [key] if key else list(_RELOAD_TASKS.keys())
    count = 0
    for k in keys:
        for t in _RELOAD_TASKS.get(k, []) or []:
            if not t.done():
                try:
                    t.cancel()
                    count += 1
                except Exception:
                    pass
        _RELOAD_TASKS.pop(k, None)
    return count


# ===================== 清理钩子 =====================
def register_hook(key, fn):
    """登记 reload 前要执行的同步清理函数（幂等，重复登记只保留一个）。"""
    if not key or not callable(fn):
        return
    hooks = _RELOAD_HOOKS.setdefault(key, [])
    if fn not in hooks:
        hooks.append(fn)


def run_hooks(key=None):
    """执行清理钩子（同步，best-effort：单个钩子异常不影响其它钩子）。"""
    keys = [key] if key else list(_RELOAD_HOOKS.keys())
    for k in keys:
        for fn in _RELOAD_HOOKS.get(k, []) or []:
            try:
                fn()
            except Exception as e:
                logger.warning(f"⚠️ 热重载清理钩子失败 {k}: {e}")
        _RELOAD_HOOKS.pop(k, None)


# ===================== web 路由 =====================
def snapshot_routes(app):
    """快照当前 app.router.routes 的对象 id，用于事后 diff 出新注册的路由。"""
    try:
        return {id(r) for r in app.router.routes}
    except Exception:
        return set()


def track_routes(app, key, before_ids):
    """把本次 register 新加的路由记到 key 名下，下次 reload 时精确摘除。"""
    if not app or not key:
        return
    try:
        new = [r for r in app.router.routes if id(r) not in before_ids]
        if new:
            _RELOAD_ROUTES[key] = new
    except Exception as e:
        logger.debug(f"路由登记跳过 {key}: {e}")


def clear_routes(app, key=None):
    """摘除登记过的路由（按对象身份，不动 FastAPI 自带路由）。返回摘除数量。"""
    if not app:
        return 0
    keys = [key] if key else list(_RELOAD_ROUTES.keys())
    drop = set()
    for k in keys:
        for r in _RELOAD_ROUTES.get(k, []) or []:
            drop.add(id(r))
        _RELOAD_ROUTES.pop(k, None)
    if not drop:
        return 0
    try:
        routes = app.router.routes
        kept = [r for r in routes if id(r) not in drop]
        removed = len(routes) - len(kept)
        routes[:] = kept
        return removed
    except Exception as e:
        logger.warning(f"⚠️ 路由摘除失败: {e}")
        return 0


def reset_route_guards():
    """调用插件模块里显式暴露的 reset_route_flag()，清掉"已注册过"开关。
    只认这个名字，不猜别的函数名，避免误调。"""
    called = []
    for name, mod in list(sys.modules.items()):
        if not name.startswith("features"):
            continue
        fn = getattr(mod, "reset_route_flag", None)
        if callable(fn):
            try:
                fn()
                called.append(name)
            except Exception as e:
                logger.warning(f"⚠️ 重置路由开关失败 {name}: {e}")
    return called

