import logging
import time
import asyncio
from pathlib import Path
from telegram import Update
from telegram.ext import ContextTypes, CommandHandler
from core.command_registry import register_handler

logger = logging.getLogger(__name__)

# 插件名称
__MODULE_NAME__ = "帮助中心"

HELP_ROOTS = ("features", "tmp_plugins")


def _plugin_map_report():
    """[2026-12-08] /help plugins：插件视角的指令映射表（原 /plugins 的职责）

    额外带上「加载失败」名单，因为这是排查插件问题的抓手，
    搬进 /help 后不能丢（原 /plugins 只看映射表，看不到失败）。
    """
    from core.command_registry import get_plugin_map

    p_map = get_plugin_map() or {}
    if not p_map:
        return "📂 库中无活跃插件。"

    # [FIX-20261214-HELP1] 重排版式 + 修「跳过模块被当成加载失败」
    #   原判定是反选（not startswith ✅），把 ⏭️ 工具模块 / ⏸ 长跑模块全算成失败；
    #   现在只把 ❌ 崩溃 / 🚫 语法错误 / ⚠️ 无入口 算失败，跳过单独成段。
    DIV = "──────────────"
    results = []
    try:
        from core.plugin_scanner import LAST_RESULTS, outcome_of
        results = list(LAST_RESULTS or [])
    except Exception as _e:
        # [FIX-20261214-ST1] 不再静默降级（旧版会算出 0 跳过/0 失败，误导排查）
        logger.warning("plugin_scanner 未更新（内存里还是没有 outcome_of）：%s", _e)
        outcome_of = None
        results = []

    def _st(r):
        return str(r.get("status", ""))

    # [FIX-20261214-ST1] 改用 outcome_of() 判定（不再认文案前缀）；reason 缺失时按旧文案兜底
    def _outcome(r):
        if outcome_of is None:
            return "failed"
        return outcome_of(r)

    def _reason(r):
        rr = r.get("reason")
        if rr:
            return str(rr)
        return "restart_required" if _st(r).startswith("⏸") else ""

    fails = [r for r in results if _outcome(r) == "failed"]
    skips_tool = [r for r in results if _outcome(r) == "skipped" and _reason(r) != "restart_required"]
    skips_long = [r for r in results if _outcome(r) == "skipped" and _reason(r) == "restart_required"]
    skipped = len(skips_tool) + len(skips_long)

    loaded = len(p_map)
    report = "🧩 <b>系统插件清单</b>\n"
    report += f"✅ {loaded} 个插件　⏭️ {skipped} 个辅助模块未加载　❌ {len(fails)} 个失败\n"
    report += f"{DIV}\n<b>已加载（{loaded}）</b>\n"

    for key in sorted(p_map.keys()):
        data = p_map[key]
        alias = data.get("alias", key)
        file_name = data.get("file", f"{key}.py")
        cmds = data.get("cmds", set())
        line = f"• <b>{alias}</b> "
        if cmds:
            line += " ".join([f"<code>/{c.lstrip('/')}</code>" for c in sorted(cmds)])
        else:
            line += "📡 后台监听"
        line += f" · <code>{file_name}</code>\n"
        report += line

    # 跳过段：按设计不加载，不是失败（⏭️ 工具模块 / ⏸ 长跑模块）
    #   [FIX-20261214-HELP2] 辅组模块有 30+ 个，全列出来会把消息撑爆，只举 6 个例子（明细看 logs）
    if skipped:
        def _short(name):
            n = str(name)
            if n.startswith("features."):
                n = n[len("features."):]
            return n.split(".")[-1] if "." in n and "/" not in n else n

        def _names(rows, cap=6):
            shown = " ".join(f"<code>{_short(r.get('name', '?'))}</code>" for r in rows[:cap])
            more = f" 等 {len(rows)} 个" if len(rows) > cap else ""
            return shown + more

        report += f"{DIV}\n⏭️ <b>按设计跳过（{skipped} 个，不是失败）</b>\n"
        if skips_tool:
            report += f"工具模块 {len(skips_tool)}：{_names(skips_tool)}（没有 register()，只被内部调用）\n"
        if skips_long:
            # [FIX-20261214-ST2] 长跑模块固定出现，口径不随重载变化；
            #   文字区分"改没改"——不改就别天天提醒重启。
            _long_changed = any("已修改" in _st(r) for r in skips_long)
            _long_note = ("—— ⚠️ 已修改，需重启容器生效" if _long_changed
                          else "—— 未改动，本次未参与重载")
            report += f"长跑模块 {len(skips_long)}：{_names(skips_long)}{_long_note}\n"

    # 失败段：只有真失败才出现，永远放在最后
    if fails:
        report += f"{DIV}\n⚠️ <b>加载失败（{len(fails)} 个，需检查）</b>\n"
        for r in fails[:8]:
            report += f"• <code>{r.get('name', '?')}</code> — {_st(r)[:60]}\n"
        if len(fails) > 8:
            report += f"• 还有 {len(fails) - 8} 个未列出（看 logs/ 下对应插件日志）\n"

    if len(report) > 3900:
        report = report[:3860] + "\n…（已截断）"
    return report


def _find_command_help(name):
    """[2026-12-08] /help <命令>：在全部 help.txt 里找以该命令开头的说明行"""
    name = name.lstrip("/").lower()
    # features/help_center/help_manager.py → 上三级才是 app 根（HELP_ROOTS 里两个目录都在 app 下）
    base = Path(__file__).resolve().parent.parent.parent
    per_mod = {}
    for root_name in HELP_ROOTS:
        root = base / root_name
        if not root.is_dir():
            continue
        for folder in sorted(root.iterdir()):
            if not folder.is_dir():
                continue
            txt = folder / "help.txt"
            if not txt.exists():
                continue
            try:
                for line in txt.read_text(encoding="utf-8", errors="ignore").splitlines():
                    s = line.strip()
                    head = s.split(" ")[0].split("-")[0].strip().lower()
                    # 只收「/cmd ... - 说明」这种正式说明行，跳过示例行/标题行
                    if head == "/" + name and " - " in s:
                        per_mod.setdefault(folder.name, []).append(s)
            except Exception:
                continue
    # 每个模块最多取 2 条（第一条是主用法，第二条通常是参数变体），防示例行刷屏
    hits = []
    for mod, lines in per_mod.items():
        for s in lines[:2]:
            hits.append((mod, s))
    return hits[:6]

def _build_tmp_parts():
    """[2026-12-30] tmp_plugins/ 下临时插件的 help.txt：单独成段（不与 features 模块混排），
    一个文件夹一个插件、各自一块、块间空行隔开。没有可读的 help.txt 就整段不出现。"""
    base = Path(__file__).resolve().parent.parent.parent   # app 根
    root = base / "tmp_plugins"
    if not root.is_dir():
        return []

    parts = [
        "🧩 <b>临时插件（tmp_plugins）</b>",
        "<i>这些是放在 tmp_plugins/ 里的插件，一个文件夹就是一个插件，各自说明独立</i>",
        "",
    ]

    found = False
    for folder in sorted(root.iterdir()):
        if not folder.is_dir():
            continue
        txt = folder / "help.txt"
        if not txt.exists():
            continue
        try:
            content = txt.read_text(encoding="utf-8", errors="ignore").strip()
        except Exception as e:
            logger.error(f"读取临时插件文档 {txt} 异常: {e}")
            continue
        if not content:
            continue
        # 与 features 段一致：转义 <>，防 Telegram HTML 解析失败整段降级
        content = content.replace("<", "&lt;").replace(">", "&gt;")
        parts.append(f"📦 <b>临时插件 / {folder.name}</b>")
        parts.append(content)
        parts.append("──────────────────")
        parts.append("")          # 块与块之间留空行，别挤在一起
        found = True

    if not found:
        return []
    parts.append("💡 管理：网页 /assets → 临时插件（同一插件再传一次＝整包替换，zztest 受保护）")
    parts.append(f"🕒 <i>数据更新时间：{time.strftime('%H:%M:%S')}</i>")
    return parts


async def _send_parts(msg, parts, max_len=4000):
    """把 parts 按长度拼成若干条消息依次发送（HTML 优先，失败降级纯文本）。返回发送条数。"""
    chunks, cur, n = [], [], 0
    for p in parts:
        pl = len(p) + 1
        if n + pl > max_len and cur:
            chunks.append("\n".join(cur))
            cur, n = [p], pl
        else:
            cur.append(p)
            n += pl
    if cur:
        chunks.append("\n".join(cur))

    for i, chunk in enumerate(chunks):
        try:
            # 先按 HTML 发送，保留官方 help.txt 里精心写的格式
            await msg.reply_text(chunk, parse_mode="HTML")
        except Exception:
            # 若内容含非法 HTML 标签解析失败，自动降级为纯文本发送，保证不崩
            # [2026-12-08] 降级时先把代码里自己加的标签剥掉，否则用户会看到裸露的 <b></b>
            plain = chunk
            for tag in ("<b>", "</b>", "<i>", "</i>", "<code>", "</code>", "<u>", "</u>", "<s>", "</s>"):
                plain = plain.replace(tag, "")
            await msg.reply_text(plain)
        if i < len(chunks) - 1:
            await asyncio.sleep(0.5)  # 避免触发频率限制
    return len(chunks)


async def handle_help(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """【指令 /help】自动扫描全量插件目录下的 help.txt 并聚合

    [2026-12-08] 三种用法：
    - /help          → 全量命令帮助（原行为）
    - /help plugins  → 插件视角的指令映射表（收编原 /plugins）
    - /help <命令>    → 单查一条命令的说明（新增，例如 /help dl）
    """
    args = [a.strip() for a in (getattr(context, "args", None) or []) if a.strip()]

    if args and args[0].lower() in ("plugins", "plugin", "插件"):
        return await update.effective_message.reply_text(_plugin_map_report(), parse_mode="HTML")

    if args:
        hits = _find_command_help(args[0])
        if not hits:
            return await update.effective_message.reply_text(
                f"❓ 没找到 <code>/{args[0].lstrip('/')}</code> 的说明。\n"
                f"看全部：/help｜看插件映射：/help plugins",
                parse_mode="HTML",
            )
        lines = [f"🔎 <code>/{args[0].lstrip('/')}</code> 说明", "━━━━━━━━━━━━━━━"]
        for mod, text in hits:
            lines.append(f"📦 {mod}：{text}")
        lines.append("━━━━━━━━━━━━━━━")
        lines.append("💡 全部命令：/help｜插件映射：/help plugins")
        return await update.effective_message.reply_text("\n".join(lines), parse_mode="HTML")


    # 1. 精准定位 features 目录
    # resolve() 获取绝对路径，parent.parent 回退到 features 根目录
    features_dir = Path(__file__).resolve().parent.parent
    
    help_parts = [
        "📖 <b>OpenBot 系统指令手册</b>",
        "━━━━━━━━━━━━━━━━━━"
    ]

    found_content = False

    try:
        # 2. 获取所有子文件夹并进行优先级排序
        if not features_dir.exists():
            raise FileNotFoundError(f"目录不存在: {features_dir}")
            
        all_dirs = [d for d in features_dir.iterdir() if d.is_dir()]
        
        def sort_logic(path_obj):
            name = path_obj.name.lower()
            if name == "basic": return (0, name)    # 最优先
            if name == "custom": return (2, name)   # 最后
            return (1, name)                        # 其他按字母排
            
        sorted_dirs = sorted(all_dirs, key=sort_logic)

        # 3. 扫描每个模块的 help.txt
        for folder in sorted_dirs:
            txt_path = folder / "help.txt"
            
            if txt_path.exists():
                try:
                    # 增加 errors='ignore' 防止编码异常
                    content = txt_path.read_text(encoding="utf-8", errors="ignore").strip()
                    if content:
                        # [2026-12-08] help.txt 是纯文本，里面的 < > 会被 Telegram 当 HTML 标签；
                        # 解析失败会让整段降级为纯文本，所以这里统一转义，作者可以放心写 <命令> 这类占位符
                        content = content.replace("<", "&lt;").replace(">", "&gt;")
                        help_parts.append(f"📦 <b>{folder.name.upper()} 模块</b>")
                        help_parts.append(content)
                        help_parts.append("──────────────────")
                        found_content = True
                except Exception as e:
                    logger.error(f"读取文档 {txt_path} 异常: {e}")

    except Exception as e:
        logger.error(f"扫描帮助目录失败: {e}")
        await update.effective_message.reply_text(f"❌ 目录扫描异常: {e}")
        return

    # 4. 最终渲染
    if not found_content:
        await update.effective_message.reply_text(
            f"📂 <b>扫描完成</b>\n未发现任何有效的 help.txt", 
            parse_mode="HTML"
        )
        return

    help_parts.append(f"🕒 <i>数据更新时间：{time.strftime('%H:%M:%S')}</i>")

    # 4.1 系统模块（features）先发
    await _send_parts(update.effective_message, help_parts)

    # 4.2 临时插件（tmp_plugins）单独一段、单独成条发，不跟系统模块堆在一起
    tmp_parts = _build_tmp_parts()
    if tmp_parts:
        await asyncio.sleep(0.5)
        await _send_parts(update.effective_message, tmp_parts)

# ===================== 统一注册入口 =====================

def register(manager):
    """
    符合 ClientManager 调用的统一注册入口
    """
    register_handler(CommandHandler("help", handle_help), __name__)
    # 修复处的 logger 移入函数内或完全顶格
    logger.info(f"✅ [{__MODULE_NAME__}] V1.0 已就绪")