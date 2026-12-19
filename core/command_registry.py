#openbot\core\command_registry.py
import logging
import os as _os  # [FIX-20261024-A-17] 移置顶（原 L193）
import re as _re    # [FIX-20261024-A-17] 移置顶（原 L194）
import sys
from typing import List, Any, Dict

logger = logging.getLogger(__name__)

# --- 全局存储容器 ---
# 使用全局变量确保热重载时数据能被清空和重建
GLOBAL_HANDLERS: List[Any] = []
# 💡 关键修改：PLUGIN_MAP 现在存储结构化字典，不再是简单的 set
PLUGIN_MAP: Dict[str, Dict[str, Any]] = {}
# 系统级持久 handler（跨热重载保留，如无效命令兜底），不受 clear_handlers 影响
SYSTEM_HANDLERS: List[Any] = []
# 【稳定逻辑键 → 系统级 handler】热重载时插件会重建守卫函数对象（身份必不相等），
#   只按对象去重会让同一守卫每次重载多挂一份；这里按显式 key 去重，同键先摘旧再挂新。
SYSTEM_HANDLER_KEYS: Dict[str, Any] = {}
# 【handler 分组登记表】PTB v21 的 Handler 用 __slots__，实例无法动态赋 handler_group 属性
# （守卫用类属性即可生效；需要给普通 MessageHandler 指定非默认组时，用 set_handler_group 登记，
#   plugin_scanner 挂载时优先读此表，避免 AttributeError）
_HANDLER_GROUP_OVERRIDES: Dict[int, int] = {}

def set_handler_group(handler: Any, group: int):
    """登记某 handler 应挂载的 PTB 组（幂等，热重载按最新值覆盖）。"""
    if handler is not None:
        _HANDLER_GROUP_OVERRIDES[id(handler)] = group

def get_handler_group_override(handler: Any):
    """取登记过的组；未登记返回 None。"""
    return _HANDLER_GROUP_OVERRIDES.get(id(handler))

# 群命令白名单回调（gm 插件启动时注册，core 不直接 import gm_db）
_get_group_cmd_whitelist_fn = None

def register_group_cmd_whitelist_provider(fn):
    global _get_group_cmd_whitelist_fn
    _get_group_cmd_whitelist_fn = fn
    logger.info("📋 群命令白名单回调已注册")

def get_group_cmd_whitelist():
    if _get_group_cmd_whitelist_fn is None:
        return []
    try:
        return _get_group_cmd_whitelist_fn() or []
    except Exception as e:
        logger.warning(f"获取群命令白名单失败: {e}")
        return []

def get_handlers(): return GLOBAL_HANDLERS
def get_plugin_map(): return PLUGIN_MAP
def get_system_handlers(): return SYSTEM_HANDLERS

def clear_handlers():
    global GLOBAL_HANDLERS, PLUGIN_MAP, _HANDLER_GROUP_OVERRIDES
    GLOBAL_HANDLERS.clear()
    PLUGIN_MAP.clear()
    _HANDLER_GROUP_OVERRIDES.clear()  # 分组登记表非系统级持久，热重载一并清空，防旧 handler 残留
    # 注意：SYSTEM_HANDLERS 故意不清空，系统级 handler 必须跨热重载保留
    logger.debug("🧹 注册器账本已清空（系统级 handler 保留）")

def register_system_handler(handler: Any, key: str = None):
    """
    注册系统级 handler（如守卫、无效命令兜底）。
    与 register_handler 的区别：加入 SYSTEM_HANDLERS，clear_handlers() 不会清除，
    热重载(load_plugins) 重挂时会与插件 handler 一起重新挂载到 Bot。

    key: 稳定逻辑键（如 "admin:ban_guard"）。热重载会重建同样的守卫函数对象，
         按对象身份去重挡不住累积（实测每次重载 +3）；
         传了 key 就按 key 处理：同键先把旧 handler 从列表摘掉，再挂新的。
    """
    if not handler:
        return handler
    if not key:
        # 未显式给 key 的（单例类）仍按对象身份去重，保持原行为
        if handler not in SYSTEM_HANDLERS:
            SYSTEM_HANDLERS.append(handler)
        return handler
    old = SYSTEM_HANDLER_KEYS.get(key)
    if old is not None and old is not handler:
        SYSTEM_HANDLERS[:] = [h for h in SYSTEM_HANDLERS if h is not old]
        logger.info(f"🔁 系统级 handler 已按 key 替换：{key}（旧实例已摘除）")
    SYSTEM_HANDLER_KEYS[key] = handler
    if handler not in SYSTEM_HANDLERS:
        SYSTEM_HANDLERS.append(handler)
    return handler


# ===================== 命令兜底（未知命令统一提示） =====================
# 命令分发器的一部分：挂命令组(-1)末尾，命令组内所有 CommandHandler 都未命中的命令
# （未知命令）统一提示。注册进 SYSTEM_HANDLERS 跨热重载保留；单例防止热重载重复注册。
_command_fallback_handler = None


async def _unknown_command_cb(update, context):
    """未知命令兜底：命令组里没有 CommandHandler 命中的命令 → 提示未知命令。
    只私聊回复（群聊由 GmCmdGuard 白名单治理，避免陌生人刷命令刷屏）。"""
    try:
        msg = update.effective_message
        if msg is None:
            return
        text = (msg.text or "").strip()
        cmd = text.split(" ")[0].lstrip("/").split("@")[0][:24]
        logger.info(f"❓ 未知命令: /{cmd}")
        chat_type = getattr(update.effective_chat, "type", "")
        if chat_type == "private":
            await msg.reply_text("❌ 未知命令，用 /help 查看支持的命令")
    except Exception as e:
        logger.warning(f"命令兜底异常: {e}")


def register_command_fallback():
    """注册命令兜底 handler（幂等单例）：
    - MessageHandler(filters.COMMAND)：匹配所有命令，但挂在命令组(-1)末尾，
      命令组内 CommandHandler 先匹配生效，只有未知命令才会落到这里。
    - SYSTEM_HANDLERS：跨热重载保留，plugin_scanner 重挂时排在所有命令之后。"""
    global _command_fallback_handler
    if _command_fallback_handler is not None:
        # 🚨 热重载修复(2026-10-20)：clear_handlers() 会清空分组登记表(_HANDLER_GROUP_OVERRIDES)，
        #   但 fallback 单例与 SYSTEM_HANDLERS 保留 → 分组登记丢失后挂载回落到默认组 0，
        #   与 CommandHandler(-1) 分组错位，导致同一条命令被「真 handler」与「fallback」重复执行、
        #   同一条 /ping 同时回 Pong 和「未知命令」两条。
        #   单例分支必须强制重登记 -1，确保 fb 始终挂在命令组(-1)末尾（未知命令才兜底）。
        set_handler_group(_command_fallback_handler, -1)
        return _command_fallback_handler
    from telegram.ext import MessageHandler, filters
    fb = MessageHandler(filters.COMMAND, _unknown_command_cb)
    set_handler_group(fb, -1)  # 命令组：与 CommandHandler 同组，但 SYSTEM 排在最后 → 未知命令兜底
    register_system_handler(fb, "core:command_fallback")
    _command_fallback_handler = fb
    logger.info("❓ 命令兜底 handler 已注册（未知命令统一提示）")
    return fb

def _ensure_plugin_entry(plugin_key: str, module_name: str, cmds_init):
    """
    公共函数：确保 PLUGIN_MAP 中存在该插件的结构化条目。
    统一处理中文别名读取与默认字段初始化，避免多处重复实现。
    """
    if plugin_key not in PLUGIN_MAP:
        module_obj = sys.modules.get(module_name)
        alias = getattr(module_obj, "__MODULE_NAME__", plugin_key.replace('_', ' ').title())
        PLUGIN_MAP[plugin_key] = {
            "alias": alias,               # 中文名称
            "file": f"{plugin_key.replace('.', '/')}.py",  # 相对路径文件名（如 admin/help_manager.py）
            "cmds": cmds_init             # 指令集（集合）
        }
    return PLUGIN_MAP[plugin_key]

def register_handler(handler: Any, module_name: str = None):
    """
    插件注册核心函数
    handler: Bot API 的 Handler 对象
    module_name: 插件的模块路径
    """
    # 1. 存入待加载列表（用于 Bot 挂载）
    if handler and handler not in GLOBAL_HANDLERS:
        GLOBAL_HANDLERS.append(handler)
    
    # 2. 提取插件唯一标识
    # 💡 修复命名碰撞：原用模块名最后一段（如 help_manager），
    #    admin/help_manager 与 help_center/help_manager 会共用同一 key 导致 UI 条目合并。
    #    现改为去 features. 前缀的完整模块路径（如 admin.help_manager），全局唯一。
    plugin_key = module_name
    if plugin_key and plugin_key.startswith("features."):
        plugin_key = plugin_key[len("features."):]
    if not plugin_key:
        plugin_key = "未分类"
    
    # 3. 初始化结构化字典（公共函数）
    entry = _ensure_plugin_entry(plugin_key, module_name, set())
    
    # 4. 自动提取 / 指令
    if handler:
        cmd_attr = getattr(handler, 'commands', getattr(handler, 'command', None))
        # ConversationHandler：从 entry_points 提取命令（如 /czbot 重置对话）
        if not cmd_attr and hasattr(handler, 'entry_points'):
            cmd_attr = []
            for ep in handler.entry_points:
                ep_cmds = getattr(ep, 'commands', None)
                if ep_cmds:
                    cmd_attr += list(ep_cmds)
        if cmd_attr:
            # 收集本 handler 的命令名清单
            if isinstance(cmd_attr, (list, tuple, set, frozenset)):
                _cmds = [f"/{str(c).lstrip('/')}" for c in cmd_attr]
            else:
                _cmds = [f"/{str(cmd_attr).lstrip('/')}"]
            # 【命令名唯一性护栏】防止同名命令互相抢：
            #   遍历已登记插件的 cmds，若本 handler 任一命令名已被其他插件登记 → 拒绝本 handler 挂载，
            #   保留先注册者。避免同名命令里后注册者抢/死掉、用户发命令拿不到。
            _conflict = None
            for _cmd in _cmds:
                for _k, _d in PLUGIN_MAP.items():
                    if _k == plugin_key or not isinstance(_d, dict):
                        continue
                    if isinstance(_d.get("cmds"), set) and _cmd in _d["cmds"]:
                        _conflict = (_cmd, _k)
                        break
                if _conflict:
                    break
            if _conflict:
                logger.error(f"🚫 命令名冲突：{_conflict[0]} 已被 {_conflict[1]} 注册，{plugin_key} 的重复注册被拒绝（避免同名命令互抢）")
                if handler in GLOBAL_HANDLERS:
                    GLOBAL_HANDLERS.remove(handler)  # 不挂载冲突 handler
                return handler
            for _cmd in _cmds:
                entry["cmds"].add(_cmd)
        
    return handler


# ===================== 命令菜单同步 =====================
# [FIX-20261024-A-17] 已删除中部重复 import os/re（移至顶部）

_PROJECT_ROOT = _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__)))


def _build_cmd_desc_map():
    """从各插件 help.txt 解析生成命令名 -> 描述 映射（按插件目录排序、去重、截断）"""
    cmd_map = {}  # cmd -> desc，首次出现优先，后续同命令跳过（同名命令在多个 help.txt 重复出现时取第一个）
    help_files = set()
    for key, data in PLUGIN_MAP.items():
        if not isinstance(data, dict):
            continue
        file_rel = data.get("file", "")
        if not file_rel:
            continue
        # data["file"] 形如 "admin/help_manager.py" → help 文件 "features/admin/help.txt"
        d = _os.path.dirname(file_rel)
        if d:
            help_files.add(_os.path.join(_PROJECT_ROOT, "features", d, "help.txt"))
    
    # 扫描临时插件 tmp_plugins/
    tmp_plugins_dir = _os.path.join(_PROJECT_ROOT, "tmp_plugins")
    if _os.path.isdir(tmp_plugins_dir):
        for plugin_name in _os.listdir(tmp_plugins_dir):
            plugin_dir = _os.path.join(tmp_plugins_dir, plugin_name)
            if _os.path.isdir(plugin_dir):
                help_file = _os.path.join(plugin_dir, "help.txt")
                if _os.path.isfile(help_file):
                    help_files.add(help_file)
    
    for hp in sorted(help_files):
        try:
            with open(hp, encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    # 支持 "/命令 - 描述" 与 "/命令 参数 - 描述"（只取第一个词作命令名）
                    m = _re.match(r"^/([A-Za-z0-9_]+)\b(?:\s*[^\s-][^-]*?)?\s*-\s*(.+)$", line)
                    if not m:
                        continue
                    cmd, desc = m.group(1), m.group(2).strip()
                    if len(desc) > 256:  # Telegram 描述上限 256 字符
                        desc = desc[:253] + "..."
                    if cmd not in cmd_map:
                        cmd_map[cmd] = desc
        except Exception:
            continue
    return cmd_map


def _build_command_menu():
    """按插件目录顺序分组生成命令菜单：同一插件的命令相邻（插件内按字母序），跨插件去重保留首个插件。"""
    from telegram import BotCommand
    help_files = set()
    for key, data in PLUGIN_MAP.items():
        if not isinstance(data, dict):
            continue
        file_rel = data.get("file", "")
        if not file_rel:
            continue
        d = _os.path.dirname(file_rel)
        if d:
            help_files.add(_os.path.join(_PROJECT_ROOT, "features", d, "help.txt"))
    tmp_plugins_dir = _os.path.join(_PROJECT_ROOT, "tmp_plugins")
    if _os.path.isdir(tmp_plugins_dir):
        for plugin_name in _os.listdir(tmp_plugins_dir):
            plugin_dir = _os.path.join(tmp_plugins_dir, plugin_name)
            if _os.path.isdir(plugin_dir):
                help_file = _os.path.join(plugin_dir, "help.txt")
                if _os.path.isfile(help_file):
                    help_files.add(help_file)
    seen = set()
    result = []
    for hp in sorted(help_files):
        items = []
        try:
            with open(hp, encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    m = _re.match(r"^/([A-Za-z0-9_]+)\b(?:\s*[^\s-][^-]*?)?\s*-\s*(.+)$", line)
                    if not m:
                        continue
                    c, d = m.group(1), m.group(2).strip()
                    if len(d) > 256:
                        d = d[:253] + "..."
                    items.append((c, d))
        except Exception:
            continue
        for c, d in sorted(items):
            if c not in seen:
                seen.add(c)
                result.append(BotCommand(c, d))
    return result


async def sync_command_menu(app) -> int:
    """同步命令菜单到 Telegram（启动/热重载后调用）。返回同步的命令数量。
    私聊（默认 scope）= 完整菜单；所有群组 scope = 空列表（群里输入 / 不显示命令）；
    已配置命令白名单的群 = 按白名单逐个同步（Chat scope 覆盖群组空列表）。"""
    if app is None:
        return 0
    try:
        from telegram import BotCommand, BotCommandScopeAllGroupChats, BotCommandScopeChat
        menu = _build_command_menu()
        if not menu:
            logger.warning("📋 命令菜单为空，跳过同步")
            return 0
        await app.bot.set_my_commands(menu)                                      # 默认（私聊等）：完整菜单
        await app.bot.set_my_commands([], scope=BotCommandScopeAllGroupChats())   # 所有群组：空（输入 / 不显示）
        # 已配置命令白名单的群：按配置逐个同步（Chat scope 优先于群组 scope）
        # 通过回调获取，core 不直接 import gm_db（解耦）
        group_cnt = 0
        try:
            for g in (get_group_cmd_whitelist() or []):
                cmds = [str(c).lstrip("/").split("@")[0] for c in (g.get("cmds") or [])]
                cmds = [c for c in cmds if c]
                if not cmds:
                    continue
                cmd_desc = _build_cmd_desc_map()
                await app.bot.set_my_commands(
                    [BotCommand(c, cmd_desc.get(c, c)) for c in cmds],
                    scope=BotCommandScopeChat(chat_id=int(g["chat_id"])),
                )
                group_cnt += 1
        except Exception as e:
            logger.warning(f"同步群命令白名单失败: {e}")
        logger.info(f"📋 命令菜单已同步：{len(menu)} 个命令（私聊完整 / 群聊空 / 白名单群 {group_cnt} 个）")
        return len(menu)
    except Exception as e:
        logger.warning(f"⚠️ 命令菜单同步失败: {e}")
        return 0


async def sync_group_cmds(app, chat_id, cmds):
    """单群命令菜单同步（web 保存群配置后调用）。cmds: 不带斜杠的命令列表；空=该群命令菜单清空。"""
    try:
        from telegram import BotCommand, BotCommandScopeChat
        if app is None:
            return
        chat_id = int(chat_id)
        clean = [str(c).lstrip("/").split("@")[0] for c in (cmds or [])]
        clean = [c for c in clean if c]
        scope = BotCommandScopeChat(chat_id=chat_id)
        if clean:
            cmd_desc = _build_cmd_desc_map()
            await app.bot.set_my_commands([BotCommand(c, cmd_desc.get(c, c)) for c in clean], scope=scope)
        else:
            await app.bot.set_my_commands([], scope=scope)
        logger.info(f"📋 单群命令菜单已同步：chat={chat_id} {len(clean)} 条")
    except Exception as e:
        logger.warning(f"⚠️ 单群命令菜单同步失败 chat={chat_id}: {e}")
