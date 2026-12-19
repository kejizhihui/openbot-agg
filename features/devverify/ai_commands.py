#openbot/features/devverify/ai_commands.py
"""
/ai命令处理：用户说人话，AI自动执行
"""
import logging
import asyncio
import os
from telegram import Update
from telegram.ext import ContextTypes
from features.devverify.ai_client import chat_with_tools
from features.devverify.ai_tools import TOOLS, get_tool_functions

logger = logging.getLogger(__name__)


async def _run_ai_task(thinking_msg, user_text):
    """后台执行AI任务，不堵塞命令通道"""
    try:
        # 准备消息
        from features.devverify.memory_store import build_memory_context, append_memory
        _mem_ctx = build_memory_context()
        _base = "你是一个聪明的中文AI助手，可以回答用户的各种问题，包括常识、聊天、解释等。如果用户需要操作Telegram bot（查询群列表、下载任务、推广配置、创建下载、发消息、扫描群统计等），你可以调用对应的工具。用中文简洁友好地回答。\n\n【执行纪律·硬规则】只要这次要动手（装插件、改配置、发消息、封禁、下载、删东西等任何写操作），第一步必须先调用 read_knowledge_file 读 '知识库/命令手册/1-工具使用纪律.md'，按里面五条执行：①先查后做 ②专用工具优先（shell 只兜底）③用 shell 前先说意图 ④干完必须回查真实验证 ⑤失败就说失败、不许编。纯聊天/纯知识问答可以跳过；跳过时不许调用任何写工具。【装插件铁律】用户说“装插件/加个命令/做个临时插件”时，必须真的调用 deploy_plugin 把插件装进 bot，不许只贴代码、不许让用户自己保存。调用用包裹模式：plugin_name=<英文名>，command=<命令名不带斜杠>，body=<只写 async handler 函数体>，例如 body 就写 await update.message.reply_text(‘hi’)。imports 和 register 由框架生成（datetime/time/random/json/re/asyncio 已自动导入），你不要写 import core / register / CommandHandler。必须同时给 description（一句话说明，如“看当前时间”），否则该命令不会出现在用户输入 / 时的菜单里。禁止出现 devverify、pyrogram、manager.register_command、manager.register_handler、app.add_handler、BasePlugin。工具返回 stage=api 或 success=false 时，按它给的骨架/报错立刻改 body 再调一次 deploy_plugin（最多 3 轮），不许直接向用户报失败。成功后看 commands_live 里有没有你的命令，没有就 get_plugin_logs 再看。\n\n【自主学习规则】每次干完活后，先判断这次有没有'以后任何AI都还用得上的可复用信息'，有就主动调用 record_memory_note 工具写一条说明进投喂箱（不要等用户要求）：\n- 【该记】可复用的操作规则/要点（如'建群拉管理员用 usernames=[\\'your_admin_username\\']'）、踩坑与修复（如'create_chat 标题不能带换行符'）、接口或功能用法（如'转发自动下载的触发方式'）、长期结论。\n- 【不记】一次性任务、临时状态（当前配置值/任务进度/群列表这种会变的）、流水账、投喂箱已有的内容。\n只写真正长期有用的，每条要人话说清楚（背景/做法/注意）。内容要简洁（300字内），过长会失败。**铁律：只要判断该记，就必须真实调用 record_memory_note 工具；在真正调用成功前，禁止在回复里说'已记入/已写入/已存'。如果只是承诺，用户会认为你没干。**"
        if _mem_ctx:
            _base += "\n\n===== 以下是你的长期记忆（用户偏好+项目知识+历史结论），必须遵守并参考 =====" + _mem_ctx
        messages = [
            {
                "role": "system",
                "content": _base
            },
            {
                "role": "user",
                "content": user_text
            }
        ]
        
        # 获取manager
        from core.context import get_manager
        manager = get_manager()
        
        # 获取工具函数
        tools = TOOLS
        tool_functions = get_tool_functions(manager)
        
        # 调用AI
        result = await chat_with_tools(messages, tools, tool_functions)

        # 干完活自动记一笔（进 ai_memory 记事本）
        try:
            append_memory(
                action=f"/ai: {user_text[:60]}",
                reason="AI对话执行",
                result=result[:200]
            )
        except Exception:
            pass

        # 编辑消息为结果（单条上限 4096，超长必须分段，否则整条发送失败 Message_too_long）
        await _deliver_long(thinking_msg, f"🤖 AI回复：\n\n{result}")
        
    except Exception as e:
        logger.error(f"❌ AI命令失败: {e}", exc_info=True)
        try:
            await thinking_msg.edit_text(f"❌ AI执行失败: {str(e)}")
        except Exception:
            pass


_LIMIT = 3500


def _split_text(text: str, limit: int = _LIMIT):
    """按行尽量整齐地切段，单段不超过 limit"""
    text = text or ""
    parts, cur = [], ""
    for ln in text.splitlines(True):
        while len(ln) > limit:
            if cur:
                parts.append(cur); cur = ""
            parts.append(ln[:limit])
            ln = ln[limit:]
        if len(cur) + len(ln) > limit:
            parts.append(cur); cur = ln
        else:
            cur += ln
    if cur:
        parts.append(cur)
    return parts or [""]


async def _deliver_long(msg, text: str, limit: int = _LIMIT):
    """先 edit 第一段，剩余分段 reply；任一段失败不影响后续"""
    parts = _split_text(text, limit)
    try:
        await msg.edit_text(parts[0])
    except Exception:
        try:
            await msg.reply_text(parts[0])
        except Exception:
            return
    for p in parts[1:]:
        try:
            await msg.reply_text(p)
        except Exception:
            break


async def ai_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/ai <你的指令> - AI助手，用自然语言控制bot（走权限矩阵，admin可用）"""
    # 权限校验（矩阵优先，回退超管）
    if not _is_admin(update):
        await update.message.reply_text("❌ 无权限")
        return
    
    # 获取用户输入
    # [FIX-20261024-C-22] 改命令前缀精确匹配（原 replace 会把文本中任意位置 "/ai" 都替换）
    raw_text = update.message.text or ""
    user_text = raw_text
    for prefix in ("/ai@", "/ai "):
        if user_text.startswith(prefix):
            user_text = user_text[len(prefix):]
            break
    else:
        if user_text == "/ai":
            user_text = ""
        elif user_text.startswith("/ai"):
            user_text = user_text[3:]
    user_text = user_text.strip()
    if not user_text:
        await update.message.reply_text(
            "🤖 AI助手\n"
            "用法：/ai 你的指令\n"
            "示例：\n"
            "  /ai 查看群列表\n"
            "  /ai 查看下载任务\n"
            "  /ai 扫描群 -1001393612161"
        )
        return
    
    # 发送"思考中"
    thinking_msg = await update.message.reply_text("🤖 AI正在思考...")
    
    # 放到后台任务里执行，不堵塞其它命令！
    asyncio.create_task(_run_ai_task(thinking_msg, user_text))


def _switch_env_model(new_main: str):
    """把 AI_MODEL 切换为 new_main 并写回 /app/.env（持久化，下次调用即生效）。

    同时维护 AI_MODEL_LIST：原主模型自动进备用、新主从备用移除，
    保证历史主模型始终可切回。"""
    envp = "/app/.env"
    if not os.path.exists(envp):
        envp = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", ".env")
    # 过最底层写守卫：.env 在白名单内允许，异常则拒绝
    from features.devverify.path_guard import guard_write
    ok, err = guard_write(envp)
    if not ok:
        return err
    import re
    with open(envp, encoding="utf-8") as f:
        lines = f.read().splitlines()
    kv = {}
    for ln in lines:
        m = re.match(r"^([A-Za-z0-9_]+)=(.*)$", ln)
        if m:
            kv[m.group(1)] = m.group(2)
    cur_main = kv.get("AI_MODEL", "")
    backups = [x.strip() for x in kv.get("AI_MODEL_LIST", "").split(",") if x.strip()]
    # 新备用：原主进备用 + (旧备用中排除新主)
    new_backups = [cur_main] if (cur_main and cur_main != new_main) else []
    for b in backups:
        if b != new_main and b not in new_backups:
            new_backups.append(b)
    out = []
    for ln in lines:
        if re.match(r"^AI_MODEL=", ln):
            out.append(f"AI_MODEL={new_main}")
        elif re.match(r"^AI_MODEL_LIST=", ln):
            out.append("AI_MODEL_LIST=" + ",".join(new_backups))
        else:
            out.append(ln)
    if not any(re.match(r"^AI_MODEL=", x) for x in out):
        out.append(f"AI_MODEL={new_main}")
    if not any(re.match(r"^AI_MODEL_LIST=", x) for x in out):
        out.append("AI_MODEL_LIST=" + ",".join(new_backups))
    # [FIX-20261212-R4] 原子写 .env（这里写坏同样会丢 token / api_hash）
    from core.atomic_io import atomic_write_text
    atomic_write_text(envp, "\n".join(out) + "\n")


def _is_admin(update) -> bool:
    """统一权限校验：优先走权限矩阵(owner+admin+.env)；矩阵不可用时回退超管ID"""
    user_id = update.effective_user.id
    try:
        from core.utils import is_admin
        from core.context import get_manager
        mgr = get_manager()
        if mgr and getattr(mgr, "config", None):
            return bool(is_admin(user_id, mgr.config))
    except Exception:
        pass
    # 回退：从 .env 的 ADMIN_ID 读取，不硬编码
    try:
        import os
        admin_id = int(os.getenv("ADMIN_ID", "0") or 0)
    except Exception:
        admin_id = 0
    return admin_id != 0 and user_id == admin_id


async def aimodels_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/aimodels - 列出已配置的AI模型及当前主模型"""
    if not _is_admin(update):
        await update.message.reply_text("❌ 无权限")
        return
    try:
        from features.devverify.ai_client import _load_env_ai
        cfg = _load_env_ai()
        lines = ["🤖 已配置AI模型："]
        lines.append(f"主模型：{cfg['model']}（当前使用）")
        all_names = [cfg["model"]] + cfg["model_list"]
        if len(all_names) > 1:
            lines.append("备用：")
            for n in cfg["model_list"]:
                lines.append(f"  • {n}")
        lines.append("用法：/aimodel <模型名> 可切换主模型")
        await update.message.reply_text("\n".join(lines))
    except Exception as e:
        await update.message.reply_text(f"❌ 获取模型列表失败: {e}")


async def aimodel_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/aimodel <模型名> - 指定使用哪个AI模型（立即生效，无需重启）"""
    if not _is_admin(update):
        await update.message.reply_text("❌ 无权限")
        return
    # [FIX-20261024-C-22] 改命令前缀精确匹配
    raw_text = update.message.text or ""
    text = raw_text
    for prefix in ("/aimodel@", "/aimodel "):
        if text.startswith(prefix):
            text = text[len(prefix):]
            break
    else:
        if text == "/aimodel":
            text = ""
        elif text.startswith("/aimodel"):
            text = text[8:]
    text = text.strip()
    if not text:
        from features.devverify.ai_client import _load_env_ai
        cfg = _load_env_ai()
        await update.message.reply_text(
            "用法：/aimodel <模型名>\n"
            f"当前主模型：{cfg['model']}\n"
            f"可用（备用）：{', '.join(cfg['model_list']) or '无'}"
        )
        return
    # 校验：必须是已配置模型（当前主或备用）之一
    from features.devverify.ai_client import _load_env_ai
    cfg = _load_env_ai()
    all_names = [cfg["model"]] + cfg["model_list"]
    if text not in all_names:
        await update.message.reply_text(
            f"❌ '{text}' 不在已配置列表中。可用模型：\n"
            f"主：{cfg['model']}\n"
            f"备：{', '.join(cfg['model_list']) or '无'}\n"
            "（如确需新增，请先改 .env 的 AI_MODEL_LIST）"
        )
        return
    _switch_env_model(text)
    await update.message.reply_text(f"✅ 已切换主模型为：{text}\n下次 /ai 调用立即生效，无需重启。")
