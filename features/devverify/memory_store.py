#openbot/features/devverify/memory_store.py
"""
devverify 记忆库读写（ai_memory 挂载目录）
- 读：用户偏好(preferences.json)、日记目录索引(知识库/变更日志)、投喂待办(digest)、干活记事本(memory.json)
- 写：干活记事本(memory.json)、知识库/变更日志(目录式日记)
每次 /ai 对话自动注入；干完活自动记一笔。
记忆目录在 /app/ai_memory（独立挂载，换设备复制即复用；不进镜像）。
"""
import os
import json
import logging
import hashlib
import threading  # [FIX-20261024-C-15] 写 memory.json 的进程内锁（/ai 与自动消化并发写）
from datetime import datetime

logger = logging.getLogger(__name__)

# [FIX-20261024-C-15] append_memory 读写锁：防止 /ai 对话与 15min 自动消化并发 append 丢记录
_mem_write_lock = threading.Lock()

# 容器内挂载目录（独立挂载：-v .../ai_memory:/app/ai_memory）
MEMORY_DIR = "/app/ai_memory"
# 投喂箱（电脑扔来给 AI 看的说明书：-v .../bot记忆投喂箱:/app/feed_box）
FEED_BOX_DIR = "/app/feed_box"

_PREFS = os.path.join(MEMORY_DIR, "preferences.json")
_MEM = os.path.join(MEMORY_DIR, "memory.json")
# digest 索引：记录哪些投喂文件已被吃透(已消化)，避免重复吃、支持按人/指纹去重
_DIGEST = os.path.join(MEMORY_DIR, "digest_index.json")
# 目录式日记：知识库（按分类文件夹+编号）+ 变更日志（项目改动史，AI 靠目录定位，不全量读源码/投喂箱）
_KNOW_DIR = os.path.join(MEMORY_DIR, "知识库")
_CHANGE_DIR = os.path.join(MEMORY_DIR, "变更日志")
# 知识库分类白名单（可扩展；AI 只能写这些文件夹，且限定在 ai_memory 内）
_KNOW_CATS = ("项目知识", "命令手册", "踩坑记录", "测试记录")
# 投喂文件指纹缓存：full路径 → (mtime, size, hash)，命中同 mtime+size 则复用 hash，省 MD5 整读
_feed_meta_cache = {}

# 各段注入上限（控制 token，避免超模型上下文）
_MAX_PREFS = 1200
# 注入总长上限：拼完所有段后若超限，按段优先级从最不重要的段开始截（偏好>能力>索引>记事>投喂待办）
_MAX_CONTEXT_TOTAL = 6000


def _read_text(path, max_len=None):
    try:
        with open(path, "r", encoding="utf-8") as f:
            t = f.read()
        return t if max_len is None or len(t) <= max_len else t[:max_len] + "\n…(截断)"
    except FileNotFoundError:
        return ""
    except Exception as e:
        logger.warning("读记忆失败 %s: %s", path, e)
        return ""


def load_preferences():
    t = _read_text(_PREFS, _MAX_PREFS)
    if not t:
        return ""
    try:
        d = json.loads(t)
        items = d.get("preferences", [])
        lines = []
        for i, p in enumerate(items, 1):
            c = p.get("内容", p) if isinstance(p, dict) else p
            lines.append(f"{i}. {c}")
        return "\n".join(lines)
    except Exception:
        return t


def load_feed_box():
    """未消化投喂清单（digest 待办，带进度+首行摘要+分批引导）：
    AI 先看摘要判断相关性，分批消化（优先高频分类），吃透沉淀后 mark_feed_digested；
    已消化的不重复注入（吃一份清一份），重复投喂靠指纹跳过。"""
    items = list_undigested()
    done = _load_digest().get("done", {})
    total = len(done) + len(items)
    if not items:
        return f"投喂箱已全部消化（{total}/{total}），无待办。"
    lines = []
    for i in items[:15]:
        seg = f"- {i['file']}（投喂:{i['by']} | {i['time']} | {i['lines']}行）"
        if i.get("summary"):
            seg += f"｜{i['summary']}"
        lines.append(seg)
    more = f"…等共{len(items)}条" if len(items) > 15 else ""
    return (f"投喂箱消化进度：已消化 {len(done)} / 共 {total}，未消化 {len(items)} 条。"
            f"（先看摘要判断相关性，分批消化、优先 当前状态/命令手册 这类高频，一次别太多；"
            f"用 digest_feed_list/read_feed_section 吃透 → 写入日记 write_note → mark_feed_digested 标记）\n"
            + "\n".join(lines) + more)


# ===================== digest（投喂箱 → 吃透 → 标记）=====================

def _load_digest():
    try:
        if os.path.exists(_DIGEST):
            return json.load(open(_DIGEST, "r", encoding="utf-8"))
    except Exception:
        pass
    return {"说明": "已消化投喂记录（digest 索引）", "done": {}}


def _save_digest(d):
    try:
        os.makedirs(MEMORY_DIR, exist_ok=True)
        # [FIX-20261212-R4] 原子写：digest 索引写坏会让 bot 重复消化/漏消化
        from core.atomic_io import atomic_write_text
        atomic_write_text(_DIGEST, json.dumps(d, ensure_ascii=False, indent=1))
    except Exception as e:
        logger.warning("保存digest索引失败: %s", e)


def _rel_path(full):
    try:
        return os.path.relpath(full, FEED_BOX_DIR)
    except Exception:
        return os.path.basename(full)


def _file_hash(full):
    try:
        with open(full, "rb") as f:
            return hashlib.md5(f.read()).hexdigest()
    except Exception:
        return ""


def _feed_file_meta(full):
    """读文件元信息（mtime/行数/指纹）。带轻量缓存：同路径+mtime+size 命中则复用 hash，
    避免每次 /ai 都对未消化大文件整读算 MD5（费 IO）。"""
    try:
        st = os.stat(full)
        mtime = st.st_mtime
        size = st.st_size
        cache = _feed_meta_cache.get(full)
        if cache and cache[0] == mtime and cache[1] == size:
            h = cache[2]
        else:
            h = _file_hash(full)[:12]
            _feed_meta_cache[full] = (mtime, size, h)
            # 只留最近 500 条缓存，防无界膨胀
            if len(_feed_meta_cache) > 500:
                for k in list(_feed_meta_cache)[:-500]:
                    _feed_meta_cache.pop(k, None)
        lines = 0
        with open(full, "r", encoding="utf-8") as f:
            lines = sum(1 for _ in f)
        return {
            "time": datetime.fromtimestamp(mtime).strftime("%Y-%m-%d %H:%M"),
            "lines": lines,
            "hash": h,
        }
    except Exception:
        return {"time": "", "lines": 0, "hash": ""}


def list_undigested():
    """未消化投喂文件清单（带投喂人/时间/行数/指纹/首行摘要），供 AI 吃透。
    去重双保险：路径已消化 或 内容指纹(hash)已消化（同名/改名重投、换目录重投都会被跳过）。"""
    if not os.path.isdir(FEED_BOX_DIR):
        return []
    done = _load_digest().get("done", {})
    done_hashes = set()
    for v in done.values():
        if isinstance(v, dict) and v.get("hash"):
            done_hashes.add(v["hash"])
    out = []
    for root, _, files in os.walk(FEED_BOX_DIR):
        for fn in files:
            if not fn.endswith(".md"):
                continue
            full = os.path.join(root, fn)
            rel = _rel_path(full)
            meta = _feed_file_meta(full)
            # 路径已消化 或 内容指纹已消化 → 不重复吃
            if rel in done:
                continue
            if meta.get("hash") and meta["hash"] in done_hashes:
                continue
            out.append({
                "file": rel,
                "by": os.path.dirname(rel) or "默认",
                "time": meta["time"],
                "lines": meta["lines"],
                "hash": meta["hash"],
                "summary": _first_line(full),
            })
    out.sort(key=lambda x: x["file"])
    return out


def _safe_feed_path(relpath):
    """[FIX-20261024-C-06] 路径守卫：join 后 abspath 归一化，校验必须位于 FEED_BOX_DIR 内。
    返回 (full_path, error)；安全时 error=None。"""
    full = os.path.abspath(os.path.join(FEED_BOX_DIR, relpath))
    feed_root = os.path.abspath(FEED_BOX_DIR)
    if not (full == feed_root or full.startswith(feed_root + os.sep)):
        return None, f"非法路径（越出投喂目录）: {relpath}"
    return full, None


def mark_digested(relpath):
    """标记投喂文件已消化（写入 digest_index）"""
    full, err = _safe_feed_path(relpath)
    if err:
        return {"success": False, "error": err}
    if not os.path.isfile(full):
        return {"success": False, "error": f"投喂文件不存在: {relpath}"}
    d = _load_digest()
    meta = _feed_file_meta(full)
    d["done"][relpath] = {
        "by": os.path.dirname(relpath) or "默认",
        "time": meta["time"],
        "lines": meta["lines"],
        "hash": meta["hash"],
        "digested_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    _save_digest(d)
    return {"success": True, "message": f"已标记消化: {relpath}"}


def read_feed_section(relpath, keyword=None, max_chars=1500):
    """回溯核对：读投喂箱某文件（可按关键词定位那段），供 AI 看历史原文"""
    full, err = _safe_feed_path(relpath)
    if err:
        return {"success": False, "error": err}
    if not os.path.isfile(full):
        return {"success": False, "error": f"投喂文件不存在: {relpath}"}
    try:
        with open(full, "r", encoding="utf-8") as f:
            text = f.read()
    except Exception as e:
        return {"success": False, "error": str(e)}
    if keyword:
        idx = text.find(keyword)
        if idx < 0:
            return {"success": False, "message": f"未找到关键词'{keyword}'", "total_chars": len(text)}
        start = max(0, idx - 200)
        seg = text[start:idx + max_chars]
    else:
        seg = text[:max_chars]
    return {
        "success": True,
        "file": relpath,
        "total_chars": len(text),
        "total_lines": text.count("\n") + 1,
        "section": seg,
    }


def load_memory_records(max_records: int = 8, max_len: int = 1400):
    """读干活记事本 memory.json 的最近几条，供 AI 每次对话参考（避免重复劳动/复用结论）"""
    try:
        if not os.path.exists(_MEM):
            return ""
        with open(_MEM, "r", encoding="utf-8") as f:
            d = json.load(f)
        recs = d.get("records", [])[-max_records:]
        lines = []
        for r in recs:
            action = (str(r.get("动作") or "")).strip()
            if not action:
                continue
            result = r.get("结果") or r.get("原因") or ""
            seg = "- " + action[:60]
            if result:
                seg += " → " + str(result)[:180]
            lines.append(seg)
        t = "\n".join(lines)
        return t if len(t) <= max_len else t[:max_len] + "\n…(截断)"
    except Exception:
        return ""


def _ensure_memory_writable(target):
    """写守卫：只允许写 ai_memory（含知识库/变更日志/索引）和投喂箱，禁止写项目代码等其它位置"""
    t = os.path.abspath(target)
    for allow in (os.path.abspath(MEMORY_DIR), os.path.abspath(FEED_BOX_DIR)):
        if t == allow or t.startswith(allow + os.sep):
            return True
    return False


def _first_line(path, n=120):
    """取文件首个非空行做摘要（去 '>' 前缀），供目录索引/消化清单判断相关性"""
    try:
        with open(path, "r", encoding="utf-8") as f:
            for line in f:
                s = line.strip().lstrip(">").strip()
                if s:
                    return s[:n]
        return ""
    except Exception:
        return ""


def list_memory_index():
    """日记目录索引（轻量）：知识库按分类+编号、变更日志按日期，附每文件首行摘要。
    AI 每次对话只注入这个目录索引来定位，要细节才 read_knowledge_file 点开。"""
    index = {"知识库": {}, "变更日志": {}}
    if os.path.isdir(_KNOW_DIR):
        for cat in sorted(os.listdir(_KNOW_DIR)):
            cat_dir = os.path.join(_KNOW_DIR, cat)
            if not os.path.isdir(cat_dir):
                continue
            files = []
            for fn in sorted(os.listdir(cat_dir)):
                if not fn.endswith(".md"):
                    continue
                full = os.path.join(cat_dir, fn)
                files.append({"file": f"知识库/{cat}/{fn}", "summary": _first_line(full)})
            if files:
                index["知识库"][cat] = files
    if os.path.isdir(_CHANGE_DIR):
        files = []
        for fn in sorted(os.listdir(_CHANGE_DIR)):
            if not fn.endswith(".md"):
                continue
            files.append({"file": f"变更日志/{fn}", "summary": _first_line(os.path.join(_CHANGE_DIR, fn))})
        if files:
            index["变更日志"]["全部"] = files
    return index


def _index_to_text(index):
    lines = []
    for group, cats in index.items():
        if not cats:
            continue
        lines.append(f"- [{group}]")
        for cat, files in cats.items():
            lines.append(f"    - {cat}:")
            for f in files:
                s = (f.get("summary") or "").strip()
                lines.append(f"        {f['file']}" + (f"｜{s}" if s else ""))
    return "\n".join(lines)


def load_knowledge_index():
    """把目录索引转成文本（轻量注入，AI 只看到结构+摘要，不全量）"""
    return _index_to_text(list_memory_index())


def read_knowledge_file(relpath, max_chars=1500):
    """读知识库/变更日志某 .md 文件（relpath 形如 '知识库/项目知识/1-整体架构.md'），AI 定位后点开用"""
    full = os.path.join(MEMORY_DIR, relpath)
    if not _ensure_memory_writable(full):
        return {"success": False, "error": "路径越界：只允许读 ai_memory 内文件"}
    if not os.path.isfile(full):
        return {"success": False, "error": f"文件不存在: {relpath}"}
    text = _read_text(full)
    return {"success": True, "file": relpath, "total_chars": len(text), "content": text[:max_chars]}


def write_note_to_dir(category, title, content="", source=""):
    """在 知识库/<category>/ 自动编号写新知识文件（1-标题.md、2-标题.md…）。
    category 限白名单（项目知识/命令手册/踩坑记录/测试记录），路径守卫，禁止写记忆区之外。"""
    if not category or "/" in category or "\\" in category or category in (".", "..", ""):
        return {"success": False, "error": "分类名非法（仅允许 项目知识/命令手册/踩坑记录/测试记录）"}
    if category not in _KNOW_CATS:
        return {"success": False, "error": f"分类不在白名单：{category}（仅允许 {'、'.join(_KNOW_CATS)}）"}
    cat_dir = os.path.join(_KNOW_DIR, category)
    if not _ensure_memory_writable(cat_dir):
        return {"success": False, "error": "禁止写记忆区之外"}
    os.makedirs(cat_dir, exist_ok=True)
    # 文件夹内全局递增序号（1、2、3…），与标题无关，保证目录有序且不重号
    import re
    safe_title = re.sub(r'[\\/:*?"<>|]', '-', str(title)).strip() or "条目"
    seq = len([f for f in os.listdir(cat_dir) if f.endswith(".md")]) + 1
    fname = f"{seq}-{safe_title}.md"
    head = ""
    if source:
        head += f"> 来源：{source}\n"
    head += f"> 记录时间：{datetime.now().strftime('%Y-%m-%d %H:%M')}\n\n"
    with open(os.path.join(cat_dir, fname), "w", encoding="utf-8") as f:
        f.write(head + (content or ""))
    return {"success": True, "file": f"知识库/{category}/{fname}", "next_index": seq + 1}


def append_change_log(files, reason="", detail=""):
    """在 变更日志/ 追加一条项目改动记录。
    同一天追加到当天文件（内部按序号分段），跨天新建 '<全局序号>-YYYY-MM-DD.md'。
    每次项目代码（含插件）改动后调用，AI 靠它追踪项目演进，不用每次全读源码。"""
    try:
        os.makedirs(_CHANGE_DIR, exist_ok=True)
        today = datetime.now().strftime("%Y-%m-%d")
        today_file = None
        for fn in os.listdir(_CHANGE_DIR):
            if today in fn and fn.endswith(".md"):
                today_file = os.path.join(_CHANGE_DIR, fn)
                break
        if not today_file:
            seq = len([f for f in os.listdir(_CHANGE_DIR) if f.endswith(".md")]) + 1
            today_file = os.path.join(_CHANGE_DIR, f"{seq}-{today}.md")
            with open(today_file, "w", encoding="utf-8") as f:
                f.write(f"# 变更日志 {today}\n")
        files_txt = ", ".join(files) if isinstance(files, (list, tuple)) else str(files)
        seg = f"\n## {datetime.now().strftime('%H:%M')} 改动: {files_txt}\n"
        if reason:
            seg += f"原因：{reason}\n"
        if detail:
            seg += f"详情：{detail}\n"
        with open(today_file, "a", encoding="utf-8") as f:
            f.write(seg)
        return {"success": True, "file": os.path.basename(today_file)}
    except Exception as e:
        logger.warning("写变更日志失败: %s", e)
        return {"success": False, "error": str(e)}


def build_memory_context():
    """拼成一段给 AI 的背景知识（每次对话注入）。
    注入的是【日记目录索引+摘要】（轻量）+偏好+最近变更日志+投喂待办+实时能力；
    AI 要细节才 read_knowledge_file 点开，非必要不读全文/不翻投喂箱。"""
    prefs = load_preferences()
    know_idx = load_knowledge_index()
    feed = load_feed_box()
    mem = load_memory_records()
    parts = []
    if prefs:
        parts.append("【用户长期偏好（必须遵守）】\n" + prefs)
    if know_idx:
        parts.append("【日记目录索引（ai_memory，看目录定位；要细节 read_knowledge_file 点开；非必要不翻投喂箱）】\n" + know_idx)
    if feed:
        parts.append("【待消化投喂（digest 待办清单，吃透后 mark_feed_digested 标记）】\n" + feed)
    if mem:
        parts.append("【AI干活记事本（最近操作记录，避免重复劳动/借鉴已有结论）】\n" + mem)
    # 注入实时能力清单：AI 每次对话都知道最新插件+命令（新增插件自动感知，无需刷新知识文件）
    try:
        from features.devverify.capability_scanner import get_capabilities
        cap = get_capabilities()
        feat = cap.get("features", {})
        tpl = cap.get("tmp_plugins", {})
        lines = []
        for name, info in feat.items():
            cmds = info.get("commands", [])
            # [FIX-20261024-C-09] capability_scanner 输出 key 为 "desc"，原误读 "description" 永远空串
            desc = (info.get("desc") or info.get("description") or "").strip()
            seg = f"- {name}"
            if desc:
                seg += f"：{desc}"
            if cmds:
                seg += f"（命令: {'、'.join(cmds)}）"
            lines.append(seg)
        for name, info in tpl.items():
            cmds = info.get("commands", [])
            seg = f"- {name}（临时插件）"
            if cmds:
                seg += f"（命令: {'、'.join(cmds)}）"
            lines.append(seg)
        if lines:
            parts.append("【当前项目插件与命令（实时，最新）】\n" + "\n".join(lines))
    except Exception:
        pass
    if not parts:
        return ""
    ctx = "\n\n".join(parts)
    # 总长上限：超限时按"最不重要的段先截"（能力清单>索引>记事>投喂待办；偏好最优先保留）
    if len(ctx) > _MAX_CONTEXT_TOTAL:
        # 段优先级从低到高：先截 能力清单，再 索引，再 记事，再 投喂待办；偏好永远保留
        markers = {
            "【当前项目插件与命令（实时，最新）】": 0,   # 最不重要，先截
            "【日记目录索引（ai_memory，看目录定位；要细节 read_knowledge_file 点开；非必要不翻投喂箱）】": 1,
            "【AI干活记事本（最近操作记录，避免重复劳动/借鉴已有结论）】": 2,
            "【待消化投喂（digest 待办清单，吃透后 mark_feed_digested 标记）】": 3,
        }
        ordered = []
        pref = None
        for part in parts:
            if part.startswith("【用户长期偏好（必须遵守）】"):
                pref = part[:_MAX_PREFS]  # 偏好保留且自身截断
                continue
            prio = 99
            for m, p in markers.items():
                if part.startswith(m):
                    prio = p
                    break
            ordered.append((prio, part))
        ordered.sort(key=lambda x: x[0])  # 低优先级在前，先被截
        final = []
        used = 0
        if pref:
            final.append(pref)
            used += len(pref)
        for _prio, part in ordered:
            if used + len(part) <= _MAX_CONTEXT_TOTAL:
                final.append(part)
                used += len(part)
            else:
                room = _MAX_CONTEXT_TOTAL - used
                if room > 120:
                    final.append(part[:room] + "\n…(总长截断)")
                break  # 预算用完，丢弃后面所有段
        ctx = "\n\n".join(final)
    return ctx


def append_memory(action, reason="", result=""):
    """干完活自动追加一条记事"""
    # [FIX-20261024-C-15] 加锁防并发读-改-写丢记录
    with _mem_write_lock:
        try:
            if not os.path.isdir(MEMORY_DIR):
                return
            mem = {"说明": "devverify 干活记事本", "初始于": "2026-10-03", "records": []}
            if os.path.exists(_MEM):
                try:
                    with open(_MEM, "r", encoding="utf-8") as f:
                        mem = json.load(f)
                except Exception:
                    mem = {"说明": "devverify 干活记事本", "records": []}
            rec = {"时间": "自动", "动作": action}
            if reason:
                rec["原因"] = reason
            if result:
                rec["结果"] = (result if isinstance(result, str) else json.dumps(result, ensure_ascii=False, default=str))[:200]
            mem.setdefault("records", []).append(rec)
            # 只保留最近 200 条，避免无限膨胀
            mem["records"] = mem["records"][-200:]
            # [FIX-20261212-R4] 原子写：记事本写坏下次读会退回空记录
            from core.atomic_io import atomic_write_text
            atomic_write_text(_MEM, json.dumps(mem, ensure_ascii=False, indent=2))
        except Exception as e:
            logger.warning("写记事本失败: %s", e)
