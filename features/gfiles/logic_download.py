# -*- coding: utf-8 -*-
"""逻辑1：下载任务 — download_tasks.db 读取（/api/data）+ 任务操作（停止/重试/删除）"""
from collections import defaultdict

from features.gfiles.shared_db import query_download_db, query_db, TASK_DONE, TASK_FAILED

# 下载任务库（core.database，download_tasks.db）—— 任务操作写库
from core.database import (
    DB_PATH as DOWNLOAD_DB_PATH, JOB_DONE, JOB_PAUSED, JOB_PENDING, JOB_CANCELLED,
    TASK_DOWNLOADING, TASK_PENDING, TASK_SKIPPED, TASK_DUP_SKIP, _db_conn as _download_db_conn,
    _now, delete_job, get_job, update_job_status,
)


# ---- look.db（web_requests 队列）：web 写请求 → 立即触发同进程消费（无轮询） ----
def _trigger():
    """请求写入后立即触发执行（非轮询：有任务就执行）"""
    try:
        from features.gfiles import context as _ctx
        _ctx.trigger()
    except Exception:
        pass


def _look_conn():
    """连接 look.db（web_requests 请求队列）；不存在时返回 None
    改成调用core.database统一连接函数，不再自己连。"""
    try:
        from core.database import _look_db_conn
        return _look_db_conn()
    except Exception:
        return None


def _notify_retry(jid):
    """写入 web_requests(type='retry', chat_id=jid)，触发同进程消费后重启该任务"""
    try:
        conn = _look_conn()
        if conn is None:
            return False
        try:
            conn.execute(
                "INSERT INTO web_requests (type, chat_id, status, created_at, updated_at) "
                "VALUES ('retry', ?, 0, ?, ?)",
                (jid, _now(), _now()),
            )
            conn.commit()
        finally:
            conn.close()
        _trigger()
        return True
    except Exception:
        return False


def handle_data(limit=60, offset=0):
    """/api/data 入口"""
    return load_data(limit=limit, offset=offset)


def load_data(limit=60, offset=0):
    """读取数据库，返回 {tasks: [...], groups: [...], dialogs: [...], total_tasks: N}
    tasks = 任务级列表（按 jid 聚合，仿推广转发任务显示）：每行一个下载任务，
           含状态徽章/进度/结果/文件明细（供详情弹窗）。

    [FIX-20261202-R8] 分页：原实现 SELECT 整张 tasks 表再在内存里聚合。
      这个接口被下载页 2 秒轮询一次，tasks 上到几十万行后每次都是全表读入 +
      几十万个 Python dict，直接把事件循环拖住（页面越用越卡、命令延迟）。
      现在按 jobs.jid 倒序取一页（默认 60 个任务、上限 500），只查这一页的 tasks；
      groups / dialogs 也基于本页聚合，另外返回 total_tasks 供前端显示"共 N 个"。
    兼容：不传参数时行为是"最近 60 个任务"，旧前端仍能正常显示。
    """
    try:
        limit = max(1, min(int(limit or 60), 500))
    except Exception:
        limit = 60
    try:
        offset = max(0, int(offset or 0))
    except Exception:
        offset = 0

    import sqlite3 as _sqlite3

    conn = _download_db_conn()
    conn.row_factory = _sqlite3.Row
    try:
        total_tasks = conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0]
        jids = [r["jid"] for r in conn.execute(
            "SELECT jid FROM jobs ORDER BY jid DESC LIMIT ? OFFSET ?", (limit, offset)
        ).fetchall()]
        if jids:
            _marks = ",".join("?" * len(jids))
            rows = conn.execute(f"""
                SELECT t.file_name, t.document_id, t.file_size, t.status, t.jid,
                       t.chat_id, t.chat_name, t.msg_id, t.updated_at,
                       COALESCE(t.source_id, '') AS source_id,
                       COALESCE(j.source, '') AS source,
                       COALESCE(j.type, '') AS jtype
                FROM tasks t LEFT JOIN jobs j ON t.jid = j.jid
                WHERE t.jid IN ({_marks})
                ORDER BY t.jid DESC, t.tid DESC
            """, jids).fetchall()
        else:
            rows = []
        _page_n = len(jids)
    finally:
        conn.close()

    # document_id 计数（判重，保留给 groups）
    id_counts = defaultdict(int)
    for r in rows:
        if r["document_id"]:
            id_counts[r["document_id"]] += 1

    # ---- 任务级聚合（按 jid）----
    jobs_map = defaultdict(lambda: {
        "jid": 0, "chat_name": "", "chat_id": 0, "source": "", "type": "",
        "total": 0, "done": 0, "downloading": 0, "failed": 0,
        "skipped": 0, "pending": 0, "size": 0, "last": "",
        "files": [], "cur_file": "",
    })
    for r in rows:
        jid = r["jid"]
        g = jobs_map[jid]
        g["jid"] = jid
        if r["chat_name"]:
            g["chat_name"] = r["chat_name"]
        if r["chat_id"]:
            g["chat_id"] = r["chat_id"]
        if r["source"]:
            g["source"] = r["source"]
        if r["jtype"]:
            g["type"] = r["jtype"]
        g["total"] += 1
        g["size"] += r["file_size"] or 0
        st = r["status"]
        if st == TASK_DONE:
            g["done"] += 1
        elif st == TASK_DOWNLOADING:
            g["downloading"] += 1
            g["cur_file"] = r["file_name"] or r["msg_id"] or ""
        elif st == TASK_FAILED:
            g["failed"] += 1
        elif st == TASK_SKIPPED or st == TASK_DUP_SKIP:
            # 源已删除 + 去重跳过 → 合并计入 skipped（web 统计卡"⏭️ 重复跳过/已删除"）
            g["skipped"] += 1
        else:
            g["pending"] += 1
        if r["updated_at"] and r["updated_at"] > g["last"]:
            g["last"] = r["updated_at"]
        if len(g["files"]) < 200:  # 明细限 200 条，防止大任务撑爆响应
            g["files"].append({
                "n": r["file_name"] or "",
                "size": r["file_size"] or 0,
                "st": st,
                "msg_id": r["msg_id"],
            })

    tasks = []
    for g in jobs_map.values():
        # 任务级状态：有下载中→1；全部完成→2；有失败→3；全部已删除→4；其余→0
        if g["downloading"] > 0:
            st = 1
        elif g["total"] > 0 and g["done"] == g["total"]:
            st = 2
        elif g["failed"] > 0:
            st = 3
        elif g["total"] > 0 and g["skipped"] == g["total"]:
            st = 4
        else:
            st = 0
        # 结果文本（与状态联动）
        res = _make_result(g, st)
        tasks.append({
            "jid": g["jid"],
            "status": st,
            "type": g["type"],
            "chat_name": g["chat_name"] or f"群 {g['chat_id']}",
            "chat_id": g["chat_id"],
            "source": g["source"],
            "total": g["total"],
            "done": g["done"],
            "failed": g["failed"],
            "skipped": g["skipped"],
            "pending": g["pending"],
            "downloading": g["downloading"],
            "size": g["size"],
            "res": res,
            "updated_at": g["last"],
            "files": g["files"],
        })
    # ---- 纯监听任务（watch 类型、无文件记录）：任务区显示"🔁 监听中" ----
    try:
        from core.database import JOB_LISTENING as _JL
        conn = _download_db_conn()
        try:
            wrows = conn.execute(
                "SELECT jid, source FROM jobs WHERE type='watch' AND status=?", (_JL,)
            ).fetchall()
        finally:
            conn.close()
        if wrows:
            name_map = {}
            try:
                for r in query_db("SELECT chat_id, chat_name FROM dialogs"):
                    name_map[str(r["chat_id"])] = r["chat_name"] or ""
            except Exception:
                pass
            exist = {t["jid"] for t in tasks}
            for jid, source in wrows:
                if jid in exist:
                    continue
                tasks.append({
                    "jid": jid, "status": 5, "type": "watch",
                    "chat_name": name_map.get(str(source), "") or f"群 {source}",
                    "chat_id": int(source) if str(source).lstrip("-").isdigit() else 0,
                    "source": str(source), "total": 0, "done": 0, "failed": 0,
                    "skipped": 0, "pending": 0, "downloading": 0, "size": 0,
                    "res": "🔁 持续监听该群新内容，自动下载", "updated_at": "",
                    "files": [],
                })
    except Exception:
        pass
    tasks.sort(key=lambda x: x["jid"], reverse=True)

    # ---- 群聚合（保留：按 chat_id+chat_name 组合键）----
    groups_map = defaultdict(lambda: {
        "id": 0, "name": "", "jobs": set(), "files": 0, "size": 0,
        "done": 0, "failed": 0, "noid": 0, "dup": 0,
        "last": "", "sources": set(), "source_ids": set(),
    })
    for r in rows:
        key = (r["chat_id"], r["chat_name"])
        g = groups_map[key]
        g["id"] = r["chat_id"]
        g["name"] = r["chat_name"] or f"群 {r['chat_id']}"
        g["jobs"].add(r["jid"])
        g["files"] += 1
        g["size"] += r["file_size"] or 0
        if r["status"] == TASK_DONE:
            g["done"] += 1
        elif r["status"] == TASK_FAILED:
            g["failed"] += 1
        if not r["document_id"]:
            g["noid"] += 1
        elif id_counts[r["document_id"]] > 1:
            g["dup"] += 1
        if r["source"]:
            g["sources"].add(r["source"])
        if r["source_id"]:
            g["source_ids"].add(r["source_id"])
        if r["updated_at"] and r["updated_at"] > g["last"]:
            g["last"] = r["updated_at"]

    groups = [{
        "id": g["id"], "name": g["name"], "jobs": len(g["jobs"]),
        "files": g["files"], "size": g["size"], "done": g["done"],
        "failed": g["failed"], "noid": g["noid"], "dup": g["dup"],
        "last": g["last"], "sources": sorted(g["sources"]),
        "source_ids": sorted(g["source_ids"]),
    } for g in groups_map.values()]
    groups.sort(key=lambda x: (x["name"] or "").lower())

    # ---- 全部对话列表（保留）----
    dialogs = []
    try:
        d_rows = query_db(
            "SELECT chat_id, chat_name, chat_type, username, updated_at FROM dialogs ORDER BY chat_name"
        )
        g_by_id = {g["id"]: g for g in groups}
        for r in d_rows:
            g = g_by_id.get(r["chat_id"])
            dialogs.append({
                "id": r["chat_id"],
                "name": r["chat_name"] or f"群 {r['chat_id']}",
                "type": r["chat_type"] or "",
                "username": r["username"] or "",
                "updated_at": r["updated_at"] or "",
                "has_tasks": g is not None,
                "tasks": None if g is None else {
                    "files": g["files"], "size": g["size"],
                    "done": g["done"], "failed": g["failed"],
                    "dup": g["dup"], "noid": g["noid"],
                    "last": g["last"], "sources": g["sources"],
                    "source_ids": g["source_ids"],
                },
            })
    except Exception:
        pass

    return {
        "tasks": tasks, "groups": groups, "dialogs": dialogs,
        "total_tasks": total_tasks, "limit": limit, "offset": offset,
        "has_more": (offset + _page_n) < total_tasks,
    }


def _fmt_size(b):
    if not b:
        return "0 B"
    u = ["B", "KB", "MB", "GB", "TB"]
    i = 0
    while b >= 1024 and i < len(u) - 1:
        b /= 1024
        i += 1
    return (f"{b:.0f}" if b >= 100 else f"{b:.1f}") + " " + u[i]


def _make_result(g, st):
    """按任务聚合状态生成结果列文本（仿转发任务结果列）"""
    total, done, failed, skipped = g["total"], g["done"], g["failed"], g["skipped"]
    if st == 1:
        base = f"正在下载：{g['cur_file'] or '-'}"
        tail = f"（已完成 {done}/{total}）" if done else ""
        return base + tail
    if st == 2:
        return f"✅ 全部下载完成，共 {_fmt_size(g['size'])}"
    if st == 3:
        parts = []
        if done:
            parts.append(f"✅ {done} 完成")
        if failed:
            parts.append(f"❌ {failed} 失败")
        if skipped:
            parts.append(f"⚠️ {skipped} 已删除")
        return " · ".join(parts) if parts else "❌ 下载失败"
    if st == 4:
        return f"⚠️ {skipped} 个已删除（源文件失效）"
    if total == 0:
        return "（无文件记录）"
    if done:
        return f"⏳ 等待下载（已完成 {done}/{total}）"
    return "⏳ 排队中..."


# ===================== 任务操作（web POST 接口） =====================
def post_stop(body):
    """⏹ 停止任务：jobs.status → JOB_PAUSED（引擎下载循环检测到暂停即退出）"""
    jid = int(body.get("jid") or 0)
    if not jid:
        return {"error": "缺少 jid"}
    job = get_job(jid)
    if not job:
        return {"error": f"任务 #{jid} 不存在"}
    if job["status"] in (JOB_DONE, JOB_PAUSED):
        return {"error": f"任务 #{jid} 当前不可停止（状态已结束）"}
    update_job_status(jid, JOB_PAUSED)
    return {"ok": True, "task_id": jid, "msg": f"已提交停止任务 #{jid}"}


def post_retry(body):
    """↻ 重试任务：失败/已删除文件重置为待下载 → job 置待扫描 → 通知 bot 重启 run_job"""
    jid = int(body.get("jid") or 0)
    if not jid:
        return {"error": "缺少 jid"}
    job = get_job(jid)
    if not job:
        return {"error": f"任务 #{jid} 不存在"}
    # 1) 失败/已删除文件 → 待下载
    conn = _download_db_conn()
    try:
        conn.execute(
            "UPDATE tasks SET status = ?, updated_at = ? WHERE jid = ? AND status IN (?, ?)",
            (TASK_PENDING, _now(), jid, TASK_FAILED, TASK_SKIPPED),
        )
        conn.commit()
    finally:
        conn.close()
    # 2) job 置待扫描（run_job 会从断点继续）
    update_job_status(jid, JOB_PENDING)
    # 3) 触发同进程消费执行（与 /dl_continue 同链路）
    ok = _notify_retry(jid)
    return {"ok": True, "task_id": jid,
            "msg": "已提交重试，任务将自动继续下载" if ok else "已重置任务状态（重启后自动继续）"}


def post_delete(body):
    """🗑 删除任务：删除任务及其全部文件记录（不撤回已下载文件）"""
    jid = int(body.get("jid") or 0)
    if not jid:
        return {"error": "缺少 jid"}
    job = get_job(jid)
    if not job:
        return {"error": f"任务 #{jid} 不存在"}
    delete_job(jid)
    return {"ok": True, "task_id": jid, "msg": f"已删除任务 #{jid}"}

def post_batch(body):
    """⚡ 批量任务操作：body={action: stop|retry|delete, jids:[...]} 逐个执行"""
    action = (body.get("action") or "").strip()
    jids = body.get("jids") or []
    if action not in ("stop", "retry", "delete"):
        return {"error": "未知批量操作，应为 stop/retry/delete"}
    if not isinstance(jids, list) or not jids:
        return {"error": "缺少 jids（任务号数组）"}
    runner = {"stop": post_stop, "retry": post_retry, "delete": post_delete}[action]
    results, ok = [], 0
    for jid in jids:
        try:
            r = runner({"jid": jid})
            results.append({"jid": jid, "ok": bool(r.get("ok")), "msg": r.get("msg") or r.get("error")})
            if r.get("ok"): ok += 1
        except Exception as e:
            results.append({"jid": jid, "ok": False, "msg": f"err:{type(e).__name__}:{e}"})
    return {"ok": True, "action": action, "success": ok, "total": len(jids),
            "results": results, "msg": f"{action} 完成：成功 {ok}/{len(jids)}"}


def post_cleanup(body):
    """🧹 清理已结束任务并释放 id：删除完成/取消的任务及文件记录，并重置自增序号。
    说明：jobs/tasks 为 AUTOINCREMENT，id 只增不复用。这里清理终态任务 + 把 sqlite_sequence 归位；
    若任务表已清空，新任务从 1 重新编号（实现“释放 id，不再越来越大”）。"""
    conn = _download_db_conn()
    try:
        cur = conn.execute(
            "SELECT COUNT(*) AS n FROM jobs WHERE status IN (?, ?)", (JOB_DONE, JOB_CANCELLED)
        ).fetchone()[0]
        conn.execute(
            "DELETE FROM tasks WHERE jid IN (SELECT jid FROM jobs WHERE status IN (?, ?))",
            (JOB_DONE, JOB_CANCELLED))
        conn.execute("DELETE FROM jobs WHERE status IN (?, ?)", (JOB_DONE, JOB_CANCELLED))
        # 归位自增序号：表空→删 sequence（新id从1）；非空→设为当前最大（不再无谓累加）
        reset_note = ""
        for t, col in (("jobs", "jid"), ("tasks", "tid")):
            mx = conn.execute(f"SELECT COALESCE(MAX({col}),0) AS m FROM {t}").fetchone()[0]
            conn.execute("DELETE FROM sqlite_sequence WHERE name=?", (t,))
            if mx:
                conn.execute("INSERT INTO sqlite_sequence (name, seq) VALUES (?, ?)", (t, mx))
        jcnt = conn.execute("SELECT COUNT(*) AS n FROM jobs").fetchone()[0]
        if jcnt == 0:
            reset_note = "；任务表已清空，序号已重置，新任务从 1 重新编号"
        conn.commit()
        return {"ok": True, "cleaned": cur,
                "msg": f"已清理 {cur} 个已结束任务并释放 id 序号{reset_note}"}
    finally:
        conn.close()


import json as _json
import re as _re

_TME_LINK_RE = _re.compile(
    r'(?:https?://)?(?:www\.)?t(?:elegram)?\.me/(?:c/)?([^/\s?]+)/(\d+)',
    _re.IGNORECASE,
)


def download_by_link(body):
    """🔗 链接直接下载：解析 t.me 链接 → 写 web_requests(type='download_link') → bot 侧消费
    body: {url, aggregate, skip_dup, filter}
    filter: all/video/photo/document（可选，默认 all）→ 只下载该类型媒体
    bot 侧 mt_downloader 消费时用 Telethon 取消息/相册 → 加入下载队列。"""
    url = (body.get("url") or "").strip()
    if not url:
        return {"error": "缺少 url"}
    m = _TME_LINK_RE.search(url)
    if not m:
        return {"error": "链接格式不正确，应为 https://t.me/用户名/消息ID"}
    target, msg_id = m.group(1), int(m.group(2))
    aggregate = bool(body.get("aggregate"))
    skip_dup = bool(body.get("skip_dup"))
    flt = (body.get("filter") or "all").strip().lower()
    if flt not in ("all", "video", "photo", "document"):
        flt = "all"
    payload = _json.dumps({
        "url": url, "target": target, "msg_id": msg_id,
        "aggregate": aggregate, "skip_dup": skip_dup, "filter": flt,
    }, ensure_ascii=False)
    conn = _look_conn()
    if conn is None:
        return {"error": "look.db 不存在，请先启动 bot"}
    try:
        cur = conn.execute(
            "INSERT INTO web_requests (type, chat_id, chat_name, msg_id, payload, status, created_at, updated_at) "
            "VALUES ('download_link', 0, ?, ?, ?, 0, ?, ?)",
            (f"链接:{target}", msg_id, payload, _now(), _now()),
        )
        conn.commit()
        req_id = cur.lastrowid
    finally:
        conn.close()
    _trigger()
    return {"ok": True, "req_id": req_id, "target": target, "msg_id": msg_id,
            "msg": f"已提交链接下载（{target}/{msg_id}），已开始获取"}
