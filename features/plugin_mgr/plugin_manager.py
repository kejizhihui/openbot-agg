import os
import html
import logging
import asyncio
import shutil
import time
from pathlib import Path
from telegram import Update
from telegram.ext import ContextTypes, CommandHandler, MessageHandler, filters
from core.command_registry import register_handler, get_plugin_map
from core.utils import is_admin
from core.plugin_scanner import verify_syntax, load_plugins, load_plugins_async, ReloadBusy

logger = logging.getLogger(__name__)

# 💡 这个变量现在会被 command_registry 自动抓取作为 UI 显示的标题
__MODULE_NAME__ = "插件管理"

# 【S3热重载保护】reload 时保留进行中的插件安装会话，避免进行到一半的安装会话丢失
if "active_sessions" not in globals():
    active_sessions = {}

def get_save_dir():
    """自定义插件落盘目录。

    ★ [FIX-20261213-N02] 原来落在 features/custom/ —— 那是**镜像层**，不在 8 个挂载里，
      容器重建/打新版后用户上传的插件全部消失。改到挂载卷 tmp_plugins/ 下，
      按临时插件目录结构存（tmp_plugins/<name>/plugin.py），加载器本来就支持。
    """
    base_path = Path(__file__).resolve().parent.parent.parent  # /app
    save_dir = base_path / "tmp_plugins"
    save_dir.mkdir(parents=True, exist_ok=True)
    return save_dir


def get_tpl_config_path():
    return get_save_dir() / "config.json"


def read_enabled_plugins():
    import json
    p = get_tpl_config_path()
    if not p.exists():
        return []
    try:
        cfg = json.loads(p.read_text(encoding="utf-8"))
        items = cfg.get("enabled_plugins") or []
        return [x for x in items if isinstance(x, str) and x.strip()]
    except Exception as e:
        logger.warning(f"读取 tmp_plugins/config.json 失败: {e}")
        return []


def write_enabled_plugins(names):
    """原子写 config.json（先 .tmp 再 replace），避免写一半把插件列表弄坏。"""
    import json, os as _os
    p = get_tpl_config_path()
    cfg = {"enabled_plugins": [n for n in names if isinstance(n, str) and n.strip()],
           "disabled_plugins": []}
    tmp = str(p) + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(cfg, f, ensure_ascii=False)
    _os.replace(tmp, str(p))
    try:
        _os.chown(str(p), 999, 999)  # noqa: 容器内以 999 运行，保持属主一致
    except Exception:
        pass

def escape_html(text):
    """HTML 模式下的特殊字符转义（复用标准库 html.escape，比手写更全：额外转义引号）"""
    return html.escape(text)


# 【监听分级】动态 filter：仅在"用户处于插件上传会话（active_sessions）内"才匹配 .py 文档，
# 否则不匹配（不占用 handler 组，.py 交回普通私聊监听/投稿入口）。
# 配合 on_private_message 放低优组(1)：会话内 .py 归上传、不被投稿抢；会话外 .py 归投稿。
class _UploadSessionFilter(filters.BaseFilter):
    def filter(self, message):
        try:
            doc = getattr(message, "document", None)
            if not doc or not doc.file_name or not doc.file_name.endswith('.py'):
                return False
            chat = getattr(message, "chat", None)
            if not chat or chat.type != "private":
                return False
            uid = getattr(message.from_user, "id", None) if message.from_user else None
            return uid is not None and uid in active_sessions
        except Exception:
            return False

    def check_update(self, update):
        # 🐛 修复 BaseFilter 默认行为：BaseFilter.check_update 只判断 update 是否有
        # message（有消息即 True），不会调用子类 filter()，导致本监听匹配所有私聊消息，
        # 又因 PTB 每 group 只处理第一个匹配 handler 就 break，排在 group=0 首位会
        # 劫持并挡掉同组后续 handler（如登录监听 handle_login_steps）。
        # 正确实现：调用自身 filter() 做真实匹配。
        msg = getattr(update, "effective_message", None)
        if msg is None:
            return False
        try:
            return bool(self.filter(msg))
        except Exception:
            return False


# --- 核心业务处理器 ---

async def handle_start_add(update: Update, context: ContextTypes.DEFAULT_TYPE):
    manager = getattr(handle_start_add, "manager", None) or context.bot_data.get('manager')
    user_id = update.effective_user.id
    if not is_admin(user_id, manager.config): return

    if user_id in active_sessions:
        try: active_sessions.pop(user_id)["task"].cancel()
        except Exception as e: logger.debug(f"取消旧安装会话失败忽略: {e}")

    await update.message.reply_html(
        "⏳ <b>进入插件安装模式</b>\n请发送 <code>.py</code> 文件\n"
        "系统将执行：<code>语法预检</code> → <code>热部署</code>"
    )

    async def countdown():
        await asyncio.sleep(60)
        if user_id in active_sessions:
            active_sessions.pop(user_id)
            await update.message.reply_text("❌ 安装超时，已自动退出。")

    active_sessions[user_id] = {"task": asyncio.create_task(countdown())}

async def handle_file_upload(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    if user_id not in active_sessions: return 

    doc = update.message.document
    if not doc or not doc.file_name.endswith('.py'): return

    session = active_sessions.pop(user_id)
    session["task"].cancel()
    
    manager = getattr(handle_file_upload, "manager", None) or context.bot_data.get('manager')
    # 安全加固：只取文件名最后一段，防止路径穿越（如 ../../evil.py 写出目录）
    safe_name = Path(doc.file_name).name
    if not safe_name.endswith('.py'):
        return
    plugin_name = safe_name[:-3]
    plugin_dir = get_save_dir() / plugin_name
    save_path = plugin_dir / "plugin.py"

    # [FIX-20261213-N02] 装到 tmp_plugins/<name>/plugin.py（挂载卷），容器重建不丢。
    was_new = not plugin_dir.exists()
    try:
        plugin_dir.mkdir(parents=True, exist_ok=True)
        # 目录属主与运行用户一致（容器内 999），否则重载时读不了
        try:
            os.chown(str(plugin_dir), 999, 999)
        except Exception:
            pass
    except Exception as e:
        await update.message.reply_html(f"❌ 创建插件目录失败：<code>{escape_html(str(e))}</code>")
        return

    # [FIX-20261213-PL1] 覆盖同名插件前先备份。原来直接覆盖，失败时删掉的是新文件、
    #   旧插件已被销毁，"已回滚"实际是假的（插件消失）。
    backup_path = None
    if save_path.exists():
        await update.message.reply_text("⚠️ 发现同名插件，已备份旧文件后热覆盖...")
        try:
            backup_path = save_path.with_name(save_path.name + ".bak-" + time.strftime("%Y%m%d%H%M%S"))
            shutil.copy2(str(save_path), str(backup_path))
        except Exception as e:
            logger.warning(f"旧插件备份失败（继续部署，回滚能力受限）: {e}")
            backup_path = None

    _enabled_before = read_enabled_plugins()
    try:
        file_obj = await context.bot.get_file(doc.file_id)
        await file_obj.download_to_drive(str(save_path))
        try:
            os.chown(str(save_path), 999, 999)
        except Exception:
            pass

        if not verify_syntax(str(save_path)):
            if backup_path and backup_path.exists():
                shutil.copy2(str(backup_path), str(save_path))
            else:
                if save_path.exists(): os.remove(str(save_path))
                if was_new: shutil.rmtree(str(plugin_dir), ignore_errors=True)
            await update.message.reply_html("❌ <b>安装终止：语法错误</b>\n请检查代码缩进或括号。")
            return

        # 写进启用列表（加载器只加载 config 里启用的 tmp_plugins）
        _names = list(_enabled_before)
        if plugin_name not in _names:
            _names.append(plugin_name)
        write_enabled_plugins(_names)

        # 执行全量重载（[FIX-20261213-PL2] 异步版：每插件之间让出事件循环，不卡命令）
        await load_plugins_async(manager)

        # [FIX-20261213-PL1b] 以 load_plugins 的真实结果判定：它内部逐模块 try/except，
        #   永不抛异常，"没抛异常"不等于"装上了"。原来无论模块崩没崩都回"部署成功"。
        import core.plugin_scanner as _ps
        results = list(getattr(_ps, "LAST_RESULTS", []) or [])
        entry = next((r for r in results if r.get("name") == f"tmp/{plugin_name}"), None)
        status = (entry or {}).get("status", "未出现在加载结果")
        # ⏭️/⏸ 是"不需要 register"或"长跑模块需重启"，不算失败，不回滚
        #   [FIX-20261214-ST1] 成败判定改走 outcome_of()
        _out = _ps.outcome_of(entry) if entry else _ps.OUTCOME_FAILED
        _ok = (_out == _ps.OUTCOME_SUCCESS)
        _skip = (_out == _ps.OUTCOME_SKIPPED)
        if not _ok and not _skip:
            # 回滚文件 + 回滚启用列表（否则坏插件每次重载都报一次错）
            if backup_path and backup_path.exists():
                shutil.copy2(str(backup_path), str(save_path))
                write_enabled_plugins(_enabled_before)
            else:
                shutil.rmtree(str(plugin_dir), ignore_errors=True)
                write_enabled_plugins([n for n in _names if n != plugin_name])
            await load_plugins_async(manager)
            await update.message.reply_html(
                f"❌ <b>部署失败，已回滚</b>\n模块：<code>{escape_html(doc.file_name)}</code>"
                f"\n状态：<code>{escape_html(str(status))}</code>"
            )
            logger.error(f"插件部署失败已回滚: {doc.file_name} status={status}")
            return

        await update.message.reply_html(
            f"✅ <b>插件部署成功！</b>\n模块：<code>{escape_html(doc.file_name)}</code>"
            f"\n落盘：<code>tmp_plugins/{escape_html(plugin_name)}/</code>（挂载卷，重建容器不丢）"
        )
        logger.info(f"成功部署新插件: {doc.file_name} → tmp_plugins/{plugin_name}/plugin.py")

    except Exception as e:
        # 有备份则恢复旧插件；无备份（新装）则整个目录删掉
        if backup_path and backup_path.exists():
            shutil.copy2(str(backup_path), str(save_path))
            write_enabled_plugins(_enabled_before)
            await load_plugins_async(manager)
        else:
            shutil.rmtree(str(plugin_dir), ignore_errors=True)
            write_enabled_plugins([n for n in _enabled_before if n != plugin_name])
            try:
                await load_plugins_async(manager)
            except Exception:
                pass
        await update.message.reply_html(f"❌ <b>安装失败已回滚</b>\n错误：<code>{escape_html(str(e))}</code>")

async def handle_reload(update: Update, context: ContextTypes.DEFAULT_TYPE):
    manager = getattr(handle_reload, "manager", None) or context.bot_data.get('manager')
    if not is_admin(update.effective_user.id, manager.config): return

    wait_msg = await update.message.reply_text("🔄 正在同步插件目录...")
    try:
        await load_plugins_async(manager)
        import core.plugin_scanner as _ps
        results = list(getattr(_ps, "LAST_RESULTS", []) or [])
        # [FIX-20261214-ST1] 判失败改走 outcome_of()（不再按文案前缀）
        bad = [r for r in results if _ps.outcome_of(r) == _ps.OUTCOME_FAILED]
        if bad:
            names = ", ".join(str(r.get("name")) for r in bad[:6])
            await wait_msg.edit_text(f"⚠️ 重载完成，但有 {len(bad)} 个插件失败：{names}")
        else:
            await wait_msg.edit_text("✅ 插件全量重载完成。")
    except ReloadBusy:
        await wait_msg.edit_text("⏳ 已有一轮插件重载在进行中，本次请求已忽略，稍后再试。")
    except Exception as e:
        await wait_msg.edit_text(f"❌ 重载失败: {e}")


# [FIX-20261024-E-05] 新增 /del_plugin 卸载命令（owner-only）：删除 features/custom/<name>.py 后 reload
async def handle_del_plugin(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/del_plugin <模块名> - 卸载用户上传的插件（tmp_plugins/<name>/，兼容旧 features/custom/*.py）"""
    manager = getattr(handle_del_plugin, "manager", None) or context.bot_data.get('manager')
    if not is_admin(update.effective_user.id, manager.config):
        return
    if not context.args:
        return await update.message.reply_text("用法：/del_plugin <插件名或文件名>\n示例：/del_plugin my_plugin")
    name = context.args[0].strip()
    # 安全：只取文件名最后一段，防路径穿越
    safe_name = Path(name).name
    if safe_name.endswith(".py"):
        safe_name = safe_name[:-3]
    if not safe_name or safe_name in (".", ".."):
        return await update.message.reply_text("❌ 非法的插件名")

    # ① 新位置：tmp_plugins/<name>/（挂载卷）
    plugin_dir = get_save_dir() / safe_name
    # ② 旧位置：features/custom/<name>.py（镜像层，历史遗留）
    legacy_file = Path(__file__).resolve().parent.parent / "custom" / (safe_name + ".py")

    if not plugin_dir.exists() and not legacy_file.exists():
        return await update.message.reply_text(f"❌ 自定义插件不存在：{safe_name}")

    removed = []
    try:
        if plugin_dir.exists():
            shutil.rmtree(str(plugin_dir))
            removed.append(f"tmp_plugins/{safe_name}/")
            _names = [n for n in read_enabled_plugins() if n != safe_name]
            write_enabled_plugins(_names)
        if legacy_file.exists():
            os.remove(str(legacy_file))
            removed.append(f"features/custom/{safe_name}.py")
    except Exception as e:
        return await update.message.reply_html(f"❌ 卸载失败：<code>{escape_html(str(e))}</code>")

    await update.message.reply_text(f"🗑 已删除：{' + '.join(removed)}，正在重载...")
    try:
        await load_plugins_async(manager)
        await update.message.reply_text("✅ 插件已卸载并重载完成。")
        logger.info(f"已卸载自定义插件: {safe_name} ({', '.join(removed)})")
    except ReloadBusy:
        await update.message.reply_text("⏳ 已有一轮插件重载在进行中，本次已忽略，稍后用 /reload 确认。")
    except Exception as e:
        await update.message.reply_html(f"❌ 重载失败：<code>{escape_html(str(e))}</code>")

# [2026-12-14] /plugins 已删除：插件映射表统一走 /help plugins（含加载失败名单，能力更强）

def register(manager):
    handlers = [handle_start_add, handle_file_upload, handle_reload, handle_del_plugin]
    for h in handlers: h.manager = manager

    # 注册到全局 Registry
    # [2026-12-30] /add_plugin（60 秒内发 .py 热装）已下线，统一走网页 /assets 上传整包
    #   handle_start_add / handle_file_upload 保留不删（网页上传走的是另一条通道），只是不再挂命令入口
    register_handler(CommandHandler("reload_plugins", handle_reload), __name__)
    # ★ [FIX-20261213-N01] 加 /reload 别名：日常最顺口的名字原来回"未知命令"，
    #   容易让人以为热重载坏了。两个名字走同一个处理函数。
    register_handler(CommandHandler("reload", handle_reload), __name__)
    # [FIX-20261024-E-05] 注册卸载命令
    register_handler(CommandHandler("del_plugin", handle_del_plugin), __name__)
    register_handler(MessageHandler(_UploadSessionFilter(), handle_file_upload), __name__)

    logger.info(f"✅ [{__MODULE_NAME__}] V1.0 插件管理功能已就绪")