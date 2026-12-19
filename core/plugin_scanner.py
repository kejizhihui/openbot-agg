#openbot\core\plugin_scanner.py
import os
import importlib
import sys
import textwrap
import logging
import inspect
import ast  # 新增：用于静态语法分析
from core.command_registry import get_handlers, clear_handlers, get_plugin_map, get_system_handlers, sync_command_menu, get_handler_group_override
from core.logger import get_plugin_logger
from core import reload_registry

logger = logging.getLogger(__name__)

# 最近一次 load_plugins 的逐项结果（供 /ai 的 reload/deploy 工具读回真实状态，
# 原来 reload 只回一句"已重载"，插件崩了也报成功）
LAST_RESULTS = []

# [FIX-20261214-ST1] 状态结构化：status 是给人看的文案，outcome/reason 是给程序判断的。
#   原来 4 个消费方（/help plugins、/reload_plugins、/health、devverify 工具）+ 启动摘要
#   全都拿 status 文案做 startswith/整串相等；文案改一个字（"工具模块"→"辅助模块"）
#   就会把正常跳过误判成失败，而且不抛异常，只能靠肉眼发现。
#   现在：status 照旧展示，机器判断一律走 outcome_of()。
OUTCOME_SUCCESS = "success"
OUTCOME_SKIPPED = "skipped"
OUTCOME_FAILED = "failed"

REASON_TOOL_MODULE = "tool_module"
REASON_RESTART_REQUIRED = "restart_required"
REASON_NO_ENTRY = "no_entry"
REASON_SYNTAX_ERROR = "syntax_error"
REASON_PLUGIN_CRASHED = "plugin_crashed"
REASON_HOT_RELOAD_FAILED = "hot_reload_failed"


def make_result(name, status, outcome, reason=None):
    """扫描结果记录：status 供展示，outcome/reason 供程序判断（两者不互相依赖）。"""
    return {"name": name, "status": status, "outcome": outcome, "reason": reason}


def outcome_of(record):
    """唯一状态判定入口：先读 outcome；老记录没有 outcome 时按 status 前缀兜底。
    认不出的状态一律算 failed —— 宁可暴露异常，也不静默算成功。"""
    if not isinstance(record, dict):
        return OUTCOME_FAILED
    o = record.get("outcome")
    if o in (OUTCOME_SUCCESS, OUTCOME_SKIPPED, OUTCOME_FAILED):
        return o
    s = str(record.get("status", ""))
    if s.startswith("✅"):
        return OUTCOME_SUCCESS
    if s.startswith(("⏭️", "⏸")):
        return OUTCOME_SKIPPED
    return OUTCOME_FAILED

# [FIX-20261212-R6] 按文件 mtime 判断"改过的模块"，只 reload 真正变了的文件。
#   原实现只 reload 有 register() 的入口模块，routes.py / logic_*.py 这些"工具模块"
#   被 has_register_def 直接跳过——/reload_plugins 后入口是新的、底层还是旧的，
#   看起来成功了但业务逻辑没换（典型：改 logic_download.py 必须重启容器）。
_MTIME_CACHE = {}

# 带长跑状态/模块级锁、reload 会让"旧任务 + 新锁"错位的模块：只提示需重启，不热 reload。
_RELOAD_DENY = {
    "features/gfiles/promote_engine.py",
    "features/gfiles/promote_manager.py",
}

# [FIX-20261214-ST2] 长跑模块"这次到底有没有被改过"：changed / unchanged
#   以前这两个模块只在 mtime 变化时冒一条"跳过（需重启）"，没改就完全不出现 →
#   启动后跳过 35、/reload_plugins 后 33，看着像丢了两个。现在固定归档、口径恒定。
_DENY_STATE = {}

# [FIX-20261215-ST3] 长跑"入口"模块本进程内是否已真注册过。
#   beta.2.24 的坑：长跑分支先判断 rel_mod_path in sys.modules → continue，
#   但 promote_manager 在扫描到它之前就被 gfiles/routes→logic_auto_promote 顶层 import 了，
#   于是冷启动永远走跳过分支、register() 一次都不调 → /promote 命令与自动监听一起消失
#   （2026-12-14 17:30 beta.2.24 起，12-14 18:26 首次重启即失效）。
#   现在用"是否已注册"而不是"是否在内存里"做判据：冷启动必须真注册，重载才跳过。
_DENY_REGISTERED = set()

# [FIX-20261215-ST3b] 长跑入口"本进程内已经尝试过 register"（不论成败）。
#   为什么单列一个集合：register() 有副作用（挂事件 handler / 起补扫任务），
#   失败后若在 /reload_plugins 里再调一次，可能出现"旧 handler 没摘、新 handler 又挂"的双份监听。
#   所以每个进程只尝试一次；失败就固定报错，等重启（长跑模块本来也只能靠重启换代码）。
_DENY_ATTEMPTED = set()


def _reload_changed_modules(project_root, results):
    """把 features/ 与 tmp_plugins/ 下 mtime 变化过的、已 import 的模块就地 reload。
    只处理已加载的模块：没加载过的模块下次 import 时天然读新文件，不必提前 import。"""
    for base in ("features", "tmp_plugins"):
        base_dir = os.path.join(project_root, base)
        if not os.path.isdir(base_dir):
            continue
        for root, _, files in os.walk(base_dir):
            if "__pycache__" in root:
                continue
            for file in files:
                if not file.endswith(".py"):
                    continue
                full_path = os.path.join(root, file)
                rel_path = os.path.relpath(full_path, project_root)
                rel_mod = rel_path.replace(".py", "").replace(os.sep, ".")
                try:
                    mtime = os.path.getmtime(full_path)
                except Exception:
                    continue
                if _MTIME_CACHE.get(rel_path) == mtime:
                    continue
                # [FIX-20261214-ST2] 长跑模块在这里只记"改没改"，不再往结果里塞条目：
                #   条目统一由 features 扫描段按长跑模块归档，避免同一个文件被算两次
                #   （原来启动时 promote_engine 既算工具模块又算长跑模块，35 就是这么来的）。
                if rel_path.replace(os.sep, "/") in _RELOAD_DENY:
                    _prev = _MTIME_CACHE.get(rel_path)
                    _DENY_STATE[rel_path.replace(os.sep, "/")] = (
                        "changed" if (_prev is not None and _prev != mtime) else "unchanged")
                    _MTIME_CACHE[rel_path] = mtime
                    continue
                # [FIX-20261213-PL4] 缓存只在 reload 成功后写：原来先写缓存再 reload，
                #   reload 失败后该文件 mtime 已在缓存里，之后再也不会重试，坏代码永久钉住。
                if rel_mod not in sys.modules:
                    continue
                try:
                    importlib.reload(sys.modules[rel_mod])
                    _MTIME_CACHE[rel_path] = mtime
                    logger.info(f"🔄 已热更新模块 {rel_mod}")
                except Exception as e:
                    _MTIME_CACHE.pop(rel_path, None)
                    logger.error(f"❌ 热更新模块失败 {rel_mod}: {e}", exc_info=True)
                    results.append(make_result(rel_mod, "❌ 热更新失败", OUTCOME_FAILED, REASON_HOT_RELOAD_FAILED))

def verify_syntax(file_path):
    """
    【沙盒第一层：静态语法校验】
    在不运行代码的情况下，检查 Python 文件是否存在语法错误。
    """
    try:
        with open(file_path, "r", encoding="utf-8") as f:
            source = f.read()
        ast.parse(source)
        return True
    except SyntaxError as e:
        logger.error(f"🚫 插件语法错误 [{os.path.basename(file_path)}]: 第 {e.lineno} 行 - {e.msg}")
        return False
    except Exception as e:
        logger.error(f"读取插件文件失败: {e}")
        return False


def has_register_def(file_path):
    """【沙盒入口预检】静态检查：模块顶层是否定义了 register 函数（入口模块才 import）。
    没有 register 的为工具/数据/服务模块，直接跳过，不 import、不显示为插件。
    AST 解析失败时保守放行（返回 True），走原 import 流程，避免误杀。"""
    try:
        with open(file_path, "r", encoding="utf-8") as f:
            tree = ast.parse(f.read())
        for node in tree.body:
            if isinstance(node, ast.FunctionDef) and node.name == "register":
                return True
        return False
    except Exception:
        return True

def _load_plugins_gen(manager=None):
    """
    V2.6 工业级注入扫描器（生成器版）
    特性：AST语法沙盒、动态日志分流、热重载支持、依赖缺失识别
    [FIX-20261213-PL2] 原来是一个大同步函数：/reload_plugins 从 handler 里直接调用，
      一次性 import+register 全部插件，几秒钟内事件循环完全停摆（命令、心跳、轮询全卡）。
      现在拆成生成器，每处理完一个插件 yield 一次；同步入口 load_plugins() 直接耗尽它，
      异步入口 load_plugins_async() 在每个 yield 之间 await 让出事件循环。
      注册表改动仍然全部发生在事件循环线程里（不上线程池），避免并发改 PTB handler。
    """
    global LAST_RESULTS
    app = manager.bot_app if manager else None
    # [FIX-20261212-R6b] 路由挂在 FastAPI 的 manager.web_app（7777），不是 PTB 的 bot_app。
    #   之前拿 bot_app 去快照路由 → 报 "'Application' object has no attribute 'router'"，
    #   等于路由一条都没登记。这里分开取。
    web_app = getattr(manager, "web_app", None) if manager else None
    if app: 
        clear_handlers()
        # [FIX-20261212-R6] 热重载前先清干净"插件上一轮留下的东西"：
        #   ① 跑清理钩子（插件自己停后台循环/释放资源）；② 取消登记过的后台任务；
        #   ③ 摘掉上一轮注册的 web 路由（否则 routes 只会越堆越多、请求永远命中旧闭包）；
        #   ④ 清掉模块级"已注册"开关（否则 gfiles 这类守卫会挡住重新注册）。
        try:
            reload_registry.run_hooks()
            _cancelled = reload_registry.cancel_tasks()
            _dropped = reload_registry.clear_routes(web_app)
            _flags = reload_registry.reset_route_guards()
            if _cancelled or _dropped or _flags:
                logger.info(
                    f"🧹 热重载清理：后台任务 {_cancelled} 个 / 路由 {_dropped} 条 / 路由开关 {len(_flags)} 个")
        except Exception as e:
            logger.warning(f"⚠️ 热重载清理异常: {e}")
    
    project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    results = []

    if project_root not in sys.path:
        sys.path.insert(0, project_root)

    # [FIX-20261212-R6] 先按 mtime 热更新改过的"工具模块"（routes/logic_* 等），再重挂入口。
    try:
        _reload_changed_modules(project_root, results)
    except Exception as e:
        logger.warning(f"⚠️ 工具模块热更新异常: {e}")

    # ========== 第一步：加载正式插件（features/） ==========
    features_dir = os.path.join(project_root, "features")
    if os.path.exists(features_dir):
        for root, _, files in os.walk(features_dir):
            if "__pycache__" in root: continue
            
            for file in files:
                if file.endswith(".py") and not file.startswith("__"):
                    full_path = os.path.join(root, file)
                    
                    # 1. 静态预检
                    if not verify_syntax(full_path):
                        results.append(make_result(file, "🚫 语法错误", OUTCOME_FAILED, REASON_SYNTAX_ERROR))
                        continue

                    try:
                        path_display = os.path.relpath(full_path, features_dir).replace(".py", "").replace(os.path.sep, "/")
                        rel_mod_path = os.path.relpath(full_path, project_root).replace(".py", "").replace(os.path.sep, ".")
                        _deny_cold = False

                        # 1.4 长跑模块（持锁/持后台任务）：固定归档为"长跑模块"，不参与热 reload
                        #   [FIX-20261214-ST2] 口径恒定：不管启动还是重载，这两个永远在跳过段里，
                        #   只是文字区分"未改动 / 已修改需重启"。同时也堵住原来这里对
                        #   promote_manager 做 importlib.reload 的隐患（旧任务 + 新锁错位）。
                        rel_norm = os.path.relpath(full_path, project_root).replace(os.sep, "/")
                        if rel_norm in _RELOAD_DENY:
                            if not has_register_def(full_path):
                                # 冷启动：引擎没有 register，由 promote_manager 包内 import 带起来
                                results.append(make_result(path_display, "🔒 长跑模块（启动时由包内加载，改后需重启）", OUTCOME_SKIPPED, REASON_RESTART_REQUIRED))
                                continue
                            # [FIX-20261215-ST3] 入口类长跑模块：只禁止 reload，不禁止注册。
                            #   判据改"本进程是否已注册"，不再用"是否已在 sys.modules"——
                            #   后者会让被包内提前 import 的 promote_manager 冷启动直接跳过 register。
                            if rel_norm in _DENY_REGISTERED:
                                _st = ("🔒 长跑模块（已修改，需重启生效）" if _DENY_STATE.get(rel_norm) == "changed"
                                       else "🔒 长跑模块（未改动，未参与重载）")
                                results.append(make_result(path_display, _st, OUTCOME_SKIPPED, REASON_RESTART_REQUIRED))
                                continue
                            # [FIX-20261215-ST3b] 本进程已尝试过但没注册成功：不再重试，避免副作用叠加
                            if rel_norm in _DENY_ATTEMPTED:
                                results.append(make_result(path_display, "❌ 长跑模块（启动时注册失败，需重启排查日志）",
                                                           OUTCOME_FAILED, REASON_PLUGIN_CRASHED))
                                continue
                            _DENY_ATTEMPTED.add(rel_norm)
                            _deny_cold = True  # 冷启动首次：必须真注册，结果仍归长跑段

                        # 1.5 静态入口预检：没有 register 的工具/数据/服务模块不 import，直接跳过
                        if not has_register_def(full_path):
                            results.append(make_result(path_display, "⏭️ 跳过（工具模块）", OUTCOME_SKIPPED, REASON_TOOL_MODULE))
                            continue

                        # 2. 尝试导入
                        #   [FIX-20261215-ST3] 长跑入口冷启动：模块可能已被包内提前 import，
                        #   此时只复用对象、不 reload（避免旧任务+新锁错位），随后照常 register。
                        if _deny_cold and rel_mod_path in sys.modules:
                            module = sys.modules[rel_mod_path]
                        elif rel_mod_path in sys.modules:
                            module = importlib.reload(sys.modules[rel_mod_path])
                        else:
                            module = importlib.import_module(rel_mod_path)
                        
                        # 3. 动态日志注入
                        plugin_logger = get_plugin_logger(rel_mod_path)
                        setattr(module, "logger", plugin_logger)
                        
                        for _, obj in inspect.getmembers(module):
                            if inspect.isclass(obj) and obj.__module__ == rel_mod_path:
                                setattr(obj, "logger", plugin_logger)

                        # 4. 注册与入口校验
                        _route_before = reload_registry.snapshot_routes(web_app) if web_app else None
                        if hasattr(module, "register"):
                            sig = inspect.signature(module.register)
                            if len(sig.parameters) > 0:
                                module.register(manager)
                            else:
                                module.register()
                            if web_app and _route_before is not None:
                                reload_registry.track_routes(web_app, rel_mod_path, _route_before)

                            if _deny_cold:
                                _DENY_REGISTERED.add(rel_norm)
                                results.append(make_result(path_display, "🔒 长跑模块（启动已注册，改后需重启）", OUTCOME_SKIPPED, REASON_RESTART_REQUIRED))
                            else:
                                results.append(make_result(path_display, "✅ 成功", OUTCOME_SUCCESS))
                        else:
                            results.append(make_result(path_display, "⚠️ 无入口", OUTCOME_FAILED, REASON_NO_ENTRY))

                    except Exception as e:
                        logger.error(f"❌ 运行期异常 [{file}]: {e}", exc_info=True)
                        results.append(make_result(path_display, "❌ 崩溃", OUTCOME_FAILED, REASON_PLUGIN_CRASHED))
                    yield None  # [FIX-20261213-PL2] 每处理完一个正式插件让出一次

    # ========== 第二步：加载临时插件（tmp_plugins/），只加载启用的 ==========
    tmp_dir = os.path.join(project_root, "tmp_plugins")
    config_path = os.path.join(tmp_dir, "config.json")
    
    enabled_plugins = []
    if os.path.exists(config_path):
        try:
            import json
            with open(config_path, "r", encoding="utf-8") as f:
                config = json.load(f)
                enabled_plugins = config.get("enabled_plugins", [])
                # [FIX-20261209-B2] 类型校验：写错成 [123] 时 ', '.join() 会抛 TypeError，
                #   整个插件加载流程中断（bot 起不来）。这里直接过滤掉非字符串项。
                if not isinstance(enabled_plugins, list):
                    logger.error(f"❌ enabled_plugins 不是数组（{type(enabled_plugins).__name__}），已忽略")
                    enabled_plugins = []
                else:
                    enabled_plugins = [x for x in enabled_plugins if isinstance(x, str) and x.strip()]
        except Exception as e:
            logger.error(f"❌ 读取临时插件配置失败: {e}")
    
    logger.info(f"📦 临时插件：启用 {len(enabled_plugins)} 个 ({', '.join(enabled_plugins)})")
    
    for plugin_name in enabled_plugins:
        plugin_dir = os.path.join(tmp_dir, plugin_name)
        if not os.path.isdir(plugin_dir):
            logger.warning(f"⚠️ 临时插件 {plugin_name} 文件夹不存在，跳过")
            continue
        
        # 找plugin.py
        plugin_file = os.path.join(plugin_dir, "plugin.py")
        if not os.path.exists(plugin_file):
            logger.warning(f"⚠️ 临时插件 {plugin_name}/plugin.py 不存在，跳过")
            continue
        
        try:
            # 静态预检
            if not verify_syntax(plugin_file):
                results.append(make_result(f"tmp/{plugin_name}", "🚫 语法错误", OUTCOME_FAILED, REASON_SYNTAX_ERROR))
                continue
            
            rel_mod_path = f"tmp_plugins.{plugin_name}.plugin"
            path_display = f"tmp/{plugin_name}"
            
            # 导入
            if rel_mod_path in sys.modules:
                module = importlib.reload(sys.modules[rel_mod_path])
            else:
                module = importlib.import_module(rel_mod_path)
            
            # 日志注入
            plugin_logger = get_plugin_logger(rel_mod_path)
            setattr(module, "logger", plugin_logger)
            
            # 注册
            _route_before = reload_registry.snapshot_routes(web_app) if web_app else None
            if hasattr(module, "register"):
                sig = inspect.signature(module.register)
                if len(sig.parameters) > 0:
                    module.register(manager)
                else:
                    module.register()
                if web_app and _route_before is not None:
                    reload_registry.track_routes(web_app, rel_mod_path, _route_before)
                
                results.append(make_result(path_display, "✅ 成功", OUTCOME_SUCCESS))
                logger.info(f"✅ 临时插件 {plugin_name} 加载成功！")
            else:
                results.append(make_result(path_display, "⚠️ 无入口", OUTCOME_FAILED, REASON_NO_ENTRY))
        
        except Exception as e:
            logger.error(f"❌ 临时插件 {plugin_name} 加载失败: {e}", exc_info=True)
            results.append(make_result(f"tmp/{plugin_name}", "❌ 崩溃", OUTCOME_FAILED, REASON_PLUGIN_CRASHED))
        yield None  # [FIX-20261213-PL2] 每处理完一个临时插件让出一次

    # 5. 处理器重新挂载（插件 handler + 系统级 handler 一起挂，保证兜底等跨热重载不丢失）
    if app:
        # 清理旧的 handlers
        for group in list(app.handlers.keys()):
            app.handlers[group].clear()

        # 命令分发器：确保命令兜底已注册（单例幂等；SYSTEM_HANDLERS 排在所有命令之后）
        try:
            from core.command_registry import register_command_fallback
            register_command_fallback()
        except Exception:
            pass

        all_h = get_handlers() + get_system_handlers()
        for h in all_h:
            # 分组登记表优先（set_handler_group 登记，PTB v21 __slots__ 无法赋实例属性）
            _ovr = get_handler_group_override(h)
            grp = _ovr if _ovr is not None else getattr(h, "handler_group", 0)  # 守卫类自定组（-2=先拦截）；默认 0
            # 命令分发器核心：CommandHandler 统一提到命令组 -1
            #   （守卫-2 先拦截 → 命令-1 先于一切普通消息 → 普通消息 0 后处理）
            #   物理上杜绝宽松 MessageHandler（如 on_private_message）抢命令
            if grp == 0 and hasattr(h, "commands"):
                grp = -1
            app.add_handler(h, group=grp)
            if grp != 0:
                logger.info(f"🛡 高优 handler {type(h).__name__} 挂载到 group={grp}")
        logger.info(f"✅ 核心引擎同步完成：共激活 {len(all_h)} 个逻辑单元")

        # 热重载后同步命令菜单（updater 运行中才同步；启动阶段由 launcher 统一同步，避免重复）
        try:
            import asyncio
            if getattr(app, "updater", None) and app.updater.running:
                asyncio.get_running_loop().create_task(sync_command_menu(app))
                logger.info("📋 命令菜单同步已排队（热重载）")
        except Exception:
            pass

    _print_pretty_summary(results)
    LAST_RESULTS = results
    return get_handlers()

def load_plugins(manager=None):
    """同步入口（启动阶段 client_manager 用）：把生成器一次跑完，行为与历史一致。"""
    gen = _load_plugins_gen(manager)
    try:
        while True:
            next(gen)
    except StopIteration as e:
        return e.value


class ReloadBusy(Exception):
    """已有一轮重载在跑（第二次 /reload 直接拒，不再并发改注册表）。"""


_RELOAD_LOCK = None


def _reload_lock():
    global _RELOAD_LOCK
    if _RELOAD_LOCK is None:
        import asyncio
        _RELOAD_LOCK = asyncio.Lock()
    return _RELOAD_LOCK


async def load_plugins_async(manager=None):
    """异步入口（/reload_plugins、/add_plugin、/del_plugin 用）。

    - 每个插件之间 await 让出事件循环，命令/心跳/轮询不再被整段 import 卡住；
    - 用一把 asyncio 锁串行化，重载期间第二次请求抛 ReloadBusy。
    """
    import asyncio
    lock = _reload_lock()
    if lock.locked():
        raise ReloadBusy("插件重载正在进行中")
    async with lock:
        gen = _load_plugins_gen(manager)
        while True:
            try:
                next(gen)
            except StopIteration as e:
                return e.value
            await asyncio.sleep(0.01)


def _get_visual_length(text):
    return sum(2 if ord(c) > 127 else 1 for c in text)

def _print_pretty_summary(results):
    """严格保持你的 V2.6 极简风格，修复数据解析 Bug"""
    width = 65
    
    # [FIX-20261214-ST1] 分类改走 outcome_of()（原来按 status 整串相等比较，改文案即失效）
    loaded = [r for r in results if outcome_of(r) == OUTCOME_SUCCESS]
    skipped = [r for r in results if outcome_of(r) == OUTCOME_SKIPPED]
    errors = [r for r in results if outcome_of(r) == OUTCOME_FAILED]
    
    print("\n" + "═" * width)
    print(f"║ {'已加载插件' :<41} ║ {'状态' :<10} ║")
    print("╟" + "─" * 45 + "╫" + "─" * 16 + "╢")
    
    for res in loaded:
        name = res['name']
        status = res['status']
        padding = 43 - _get_visual_length(name)
        print(f"║ {name}{' ' * max(0, padding)} ║ {status :<9} ║")
    
    print("╟" + "─" * 63 + "╢")
    print(f"║ 跳过内部模块: {len(skipped)} 个{' ' * (40 - len(str(len(skipped))))} ║")
    if errors:
        print(f"║ ⚠️ 异常: {len(errors)} 个{' ' * (42 - len(str(len(errors))))} ║")
    print("╟" + "─" * 63 + "╢")
    
    p_map = get_plugin_map()
    for key_name, data in sorted(p_map.items()):
        # --- 核心适配：判断 data 是字典还是集合 ---
        if isinstance(data, dict):
            # 如果你改了 registry，这里要从字典取 cmds
            actual_cmds = data.get("cmds", set())
            display_name = data.get("alias", key_name.split('.')[-1])
        else:
            # 如果你没改 registry，data 就是原有的 set
            actual_cmds = data
            display_name = key_name.split('.')[-1]
            # 尝试找模块别名
            for m_name, m_obj in sys.modules.items():
                if m_name == key_name or m_name.endswith(key_name):
                    display_name = getattr(m_obj, "__MODULE_NAME__", display_name)
                    break
        
        # 组装指令字符串：由于 registry 里存的是带 / 的，直接 join
        cmd_str = ' '.join(list(actual_cmds)) if actual_cmds else "[监听模式]"
        
        # 💡 这里严格遵循你要求的 line 样式，一个字符都不多加
        line = f"● {display_name}: {cmd_str}"
        
        for w in textwrap.wrap(line, width=60):
            pad = 61 - _get_visual_length(w)
            print(f"║ {w}{' ' * max(0, pad)} ║")
            
    print("═" * width + "\n")

