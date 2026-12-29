# -*- coding: utf-8 -*-
"""逻辑1：下载任务 — download_tasks.db 读取（/api/data）+ 任务操作（停止/重试/删除）"""
from collections import defaultdict
import os
import re
import time

from features.gfiles.shared_db import query_download_db, query_db, TASK_DONE, TASK_FAILED

# 下载任务库（core.database，download_tasks.db）—— 任务操作写库
from core.database import (
    DOWNLOAD_DIR, DB_PATH as DOWNLOAD_DB_PATH, JOB_DONE, JOB_PAUSED, JOB_PENDING, JOB_CANCELLED,
    JOB_SCANNING, JOB_WAIT_DL, JOB_DOWNLOADING, JOB_LISTENING,
    TASK_DOWNLOADING, TASK_PENDING, TASK_SKIPPED, TASK_DUP_SKIP, _db_conn as _download_db_conn,
    _now, delete_job, get_job, update_job_status, status_text, format_speed, format_size,
)

# [FIX-20261228-E1] 任务状态（jobs.status）与文件状态（tasks.status）是两套编号，数值相同含义不同：
#   jobs: 0 待扫描 / 1 扫描中 / 2 待下载 / 3 下载中 / 4 已完成 / 5 已暂停 / 6 已取消 / 7 监听中
#   tasks: 0 待下载 / 1 下载中 / 2 已完成 / 3 失败 / 4 源已删除 / 5 去重跳过
#   旧 web 拿 tasks 聚合反推 job 状态 → 暂停(5) 被显示成"待下载"，停止按钮点了像没反应。
#   现在 job 行状态一律取 jobs.status，文件聚合只用来出数字。
_JOB_ACTIVE = (JOB_PENDING, JOB_SCANNING, JOB_WAIT_DL, JOB_DOWNLOADING, JOB_LISTENING)

# ===== [FIX-20261228-E6] 详情按"唯一文件"合并：同一 document_id 的多条消息号要能看出谁是谁的重复 =====
#   tasks 表里同一视频可能挂多条消息号（频道重发），去重时一条判"重复跳过"、另一条仍"待下载"，
#   旧的明细平铺显示 → 用户只看到"4 条消息 2 条跳过"，看不出重复关系，还误以为丢了文件。
#   现在：按 document_id 分组，选一条代表行，其余作为"重复消息"挂在它下面展示。
_INVALID_NAME_RE = re.compile(r'[\\/:*?"<>|\r\n\t]')
_FILE_PRIO = {2: 0, 1: 1, 0: 2, 3: 3, 4: 4, 5: 5}   # 已完成 > 下载中 > 待下载 > 其它
_DISK_CACHE = {}          # (chat_id, name, size) -> (bool, ts)；避免 3 秒轮询每次几千次 stat
_DISK_TTL = 90


def _safe_name(name):
    return _INVALID_NAME_RE.sub('_', str(name or ''))


def _disk_has_file(chat_id, chat_name, file_name, size):
    """盘上是否已有同名同大小的文件（只对"重复组里的待下载代表行"探测，控制开销）"""
    key = (str(chat_id), str(file_name), int(size or 0))
    now = time.time()
    hit = _DISK_CACHE.get(key)
    if hit and (now - hit[1]) < _DISK_TTL:
        return hit[0]
    ok = False
    try:
        p = os.path.join(DOWNLOAD_DIR, str(chat_id), _safe_name(chat_name), _safe_name(file_name))
        if os.path.isfile(p):
            ok = (int(size or 0) <= 0) or os.path.getsize(p) == int(size)
    except Exception:
        ok = False
    if len(_DISK_CACHE) > 5000:
        _DISK_CACHE.clear()
    _DISK_CACHE[key] = (ok, now)
    return ok


# ===== [FIX-20261229-C2] 明细分页：旧实现每个任务最多只取 200 条消息，
#   头部写"仅显示前 200 条"但没有任何翻页手段，任务里第 201 条之后的文件在界面上根本不存在，
#   连"唯一文件数"都是按这 200 条算的（会偏小）。现在抽成公共聚合函数，明细走
#   /api/dl_files 按"唯一文件"分页（默认 200 个/页），列表接口仍只带一页做摘要。
_DETAIL_PAGE = 200


def _job_template():
    """任务聚合结构的空模板（列表页与明细分页共用）"""
    return {
        "jid": 0, "chat_name": "", "chat_id": 0, "source": "", "type": "", "jtag": "",
        "jstatus": None,
        "total": 0, "done": 0, "downloading": 0, "failed": 0,
        "skipped": 0, "pending": 0, "size": 0, "pending_size": 0, "last": "",
        "files": [], "cur_file": "", "cur_size": 0, "cur_downloaded": 0,
    }


def _add_job_row(g, r, cap=_DETAIL_PAGE):
    """把一条 tasks 行累计进任务聚合结构；cap=0 表示文件明细不设上限"""
    g["jid"] = r["jid"]
    if r["chat_name"]:
        g["chat_name"] = r["chat_name"]
    if r["chat_id"]:
        g["chat_id"] = r["chat_id"]
    if r["source"]:
        g["source"] = r["source"]
    if r["jtype"]:
        g["type"] = r["jtype"]
    if r["jtag"]:
        g["jtag"] = r["jtag"]
    if r["jstatus"] is not None:
        g["jstatus"] = r["jstatus"]
    g["total"] += 1
    g["size"] += r["file_size"] or 0
    st = r["status"]
    if st == TASK_DONE:
        g["done"] += 1
    elif st == TASK_DOWNLOADING:
        g["downloading"] += 1
        g["cur_file"] = r["file_name"] or r["msg_id"] or ""
        g["cur_size"] = r["file_size"] or 0
        g["cur_downloaded"] = r["dl_bytes"] or 0
    elif st == TASK_FAILED:
        g["failed"] += 1
    elif st == TASK_SKIPPED or st == TASK_DUP_SKIP:
        # 源已删除 + 去重跳过 → 合并计入 skipped（web 统计卡"⏭️ 重复跳过/已删除"）
        g["skipped"] += 1
    else:
        g["pending"] += 1
        g["pending_size"] += r["file_size"] or 0
    if r["updated_at"] and r["updated_at"] > g["last"]:
        g["last"] = r["updated_at"]
    if (not cap) or len(g["files"]) < cap:
        g["files"].append({
            "n": r["file_name"] or "",
            "size": r["file_size"] or 0,
            "st": st,
            "msg_id": r["msg_id"],
            "dl": r["dl_bytes"] or 0,
            "doc": r["document_id"] or "",
        })


def _group_job_files(g, probe_disk=True):
    """按 document_id 把明细合并成"唯一文件 + 重复消息"，并算唯一文件数/消息数/重复数"""
    files = g.get("files") or []
    g["msg_total"] = len(files)
    if not files:
        g["uniq_total"] = 0
        g["dup_total"] = 0
        return
    groups = defaultdict(list)
    for i, f in enumerate(files):
        groups[f.get("doc") or ("m%s" % f.get("msg_id"))].append(i)
    g["uniq_total"] = len(groups)
    dup_total = 0
    for _key, idxs in groups.items():
        # 代表行：状态优先级最高者；同级取 msg_id 大的（较新的那条）
        order = sorted(idxs, key=lambda i: (_FILE_PRIO.get(files[i]["st"], 9),
                                            -int(files[i].get("msg_id") or 0)))
        cf = files[order[0]]
        cf["canon"] = True
        others = [files[i] for i in order[1:]]
        cf["dups"] = [{"msg_id": o.get("msg_id"), "st": o["st"]} for o in others]
        for o in others:
            o["canon"] = False
        dup_total += len(others)
        # 代表行还没下 → 看看盘上是不是已经有了（这种情况轮到时会直接判完成，不该显示成"待下载"）
        if probe_disk and cf["st"] == TASK_PENDING and len(idxs) > 1:
            cf["on_disk"] = _disk_has_file(g.get("chat_id"), g.get("chat_name"), cf["n"], cf["size"])
    g["dup_total"] = dup_total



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


def _notify_ctrl(jid, action, hint=""):
    """投递 devverify_requests(type='download_<action>') → 主进程 _job_controller 真执行。

    post_stop 只改 jobs.status 拦不住"正在跑的文件"（引擎按 task 队列拉分块，不逐块查
    job 状态），必须同时让主进程执行 stop：释放 job_runtime 运行锁、取消监听映射。
    与 bot /dl_stop、/dl_continue、devverify /api/devverify/download/* 走同一执行器，
    所以网页和命令永远是一条路径，不会各记一套状态。
    """
    try:
        from features.devverify import devverify_bridge as _b
        _b.ensure_table()
        conn = _b._get_conn()
        try:
            now = _now()
            conn.execute(
                "INSERT INTO devverify_requests (type, params, status, created_at, updated_at) "
                "VALUES (?, ?, 0, ?, ?)",
                (f"download_{action}", '{"jid": %d}' % int(jid), now, now),
            )
            conn.commit()
        finally:
            conn.close()
        # 唤醒主进程消费循环（拿不到 loop 也不要紧：消费循环 5s 超时兜底会自查一次）
        try:
            from core.context import get_manager
            mgr = get_manager()
            loop = getattr(mgr, "loop", None)
            if loop:
                loop.call_soon_threadsafe(_b._wakeup.set)
        except Exception:
            pass
        return True
    except Exception:
        if hint:
            logger_msg = f"[logic_download] {hint} 投递失败: {action} jid={jid}"
            try:
                print(logger_msg, flush=True)
            except Exception:
                pass
        return False


def _notify_stop(jid):
    """兼容旧调用点：投递 download_stop"""
    return _notify_ctrl(jid, "stop")


def handle_data(limit=60, offset=0):
    """/api/data 入口"""
    return load_data(limit=limit, offset=offset)


def _job_actions(jstatus, st, g, rt):
    """[FIX-20261228-E2] 任务行动作由后端判一次，前端照单渲染。

    原来"哪些按钮出现"分散在 download.html、files.html、bot 文本三处各写一套，
    谁改谁漏（网页停止后没有继续按钮就是这么来的）。这里统一口径：
      活动中(0/1/2/3/7) → 详情 + 停止 + 删除
      已暂停(5)        → 详情 + 继续 + 删除
      已完成(4)        → 详情 +（有失败才给）重试 + 删除
      已取消(6)        → 详情 + 重试 + 删除
    """
    acts = ["detail"]
    if jstatus in _JOB_ACTIVE:
        acts.append("stop")
    elif jstatus == JOB_PAUSED:
        acts.append("continue")
    elif jstatus == JOB_DONE:
        if (g.get("failed") or 0) > 0:
            acts.append("retry")
    elif jstatus == JOB_CANCELLED:
        acts.append("retry")
    else:
        # 没查到 job 行（历史脏数据）：沿用旧的按文件聚合规则
        if st in (0, 1):
            acts.append("stop")
        elif st in (3, 4):
            acts.append("retry")
    acts.append("delete")
    return acts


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
                       COALESCE(t.downloaded_bytes, 0) AS dl_bytes,
                       COALESCE(j.source, '') AS source,
                       COALESCE(j.type, '') AS jtype,
                       COALESCE(j.tag, '') AS jtag,
                       j.status AS jstatus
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
    jobs_map = defaultdict(_job_template)
    for r in rows:
        _add_job_row(jobs_map[r["jid"]], r, cap=_DETAIL_PAGE)

    # [FIX-20261228-E6] 每任务按 document_id 合并成"唯一文件 + 重复消息"
    for g in jobs_map.values():
        _group_job_files(g)

    tasks = []
    # 引擎内存里的实时速度/当前文件（与 web 同进程，直接读 job_runtime，不落库）
    try:
        from core.download_engine import job_runtime as _rt_map
    except Exception:
        _rt_map = {}
    for g in jobs_map.values():
        # 兼容字段：旧前端读 status（按文件聚合反推），保持原含义不动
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

        # ---- [FIX-20261228-E1] 任务级真状态：取 jobs.status，缺行时退回聚合值 ----
        jstatus = g["jstatus"]
        rt = _rt_map.get(g["jid"]) or {}
        speed = 0
        cur_file = g["cur_file"]
        cur_size = g["cur_size"]
        cur_dl = g["cur_downloaded"]
        if jstatus == JOB_DOWNLOADING:
            # 引擎内存优先（比 DB 里的 0.5s 落库更实时），DB 兜底
            if rt.get("current_file"):
                cur_file = rt.get("current_file") or cur_file
            if rt.get("downloaded"):
                cur_dl = int(rt.get("downloaded") or cur_dl)
            speed = int(rt.get("speed") or 0)
            # [FIX-20261228-E2] 大文件走 4 块分块下载，speed 只在每 1MB 块回调时更新一次，
            #   刚启动的十几秒 speed 恒为 0 → 前端显示空白，用户看着像"没在动"。
            #   没有瞬时值时用"启动至今平均速度"兜底；有了瞬时值立刻让位给瞬时值。
            if speed <= 0 and cur_dl > 0 and rt.get("start_time"):
                _el = max(1.0, time.time() - float(rt["start_time"]))
                speed = int(cur_dl / _el)
        # 剩余待下载字节（ETA 用）：待下载文件总大小 - 当前文件已下部分
        remain = max(0, (g["pending_size"] + cur_size) - cur_dl)
        eta = int(remain / speed) if (speed > 0 and remain > 0) else 0
        # [FIX-20261228-E3] 全局并发上限（DL_MAX_CONCURRENT=6）被别的任务占满时，
        #   本任务"已恢复"但一个文件都还没拿到并发位 → 看起来像点了继续没反应。
        #   这里如实标注"排队中"，前端据此显示提示，不假装在下载。
        queueing = bool(jstatus == JOB_DOWNLOADING and g["downloading"] == 0 and g["pending"] > 0)

        tasks.append({
            "jid": g["jid"],
            "status": st,
            "jstatus": jstatus,
            "jstatus_text": status_text(jstatus) if jstatus is not None else "",
            "actions": _job_actions(jstatus, st, g, rt),
            "busy": bool(g["downloading"] > 0),
            "type": g["type"],
            "tag": g["jtag"],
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
            "pending_size": g["pending_size"],
            "speed": speed,
            "speed_text": format_speed(speed) if speed > 0 else "",
            "queueing": queueing,
            "cur_file": cur_file,
            "cur_size": cur_size,
            "cur_downloaded": cur_dl,
            "remain_size": remain,
            "eta_sec": eta,
            "res": res,
            "updated_at": g["last"],
            "uniq_total": g.get("uniq_total", 0),
            "msg_total": g.get("msg_total", g["total"]),
            "dup_total": g.get("dup_total", 0),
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
                    "jid": jid, "status": 5, "jstatus": JOB_LISTENING,
                    "jstatus_text": status_text(JOB_LISTENING),
                    "actions": ["detail", "stop", "delete"], "busy": False,
                    "type": "watch", "tag": "",
                    "chat_name": name_map.get(str(source), "") or f"群 {source}",
                    "chat_id": int(source) if str(source).lstrip("-").isdigit() else 0,
                    "source": str(source), "total": 0, "done": 0, "failed": 0,
                    "skipped": 0, "pending": 0, "downloading": 0, "size": 0,
                    "pending_size": 0, "speed": 0, "speed_text": "",
                    "cur_file": "", "cur_size": 0, "cur_downloaded": 0,
                    "remain_size": 0, "eta_sec": 0,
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


def load_job_files(jid, page=1, size=None):
    """任务详情·文件明细分页（/api/dl_files）。

    [FIX-20261229-C2] 旧 /api/data 把每个任务的文件明细硬截在 200 条，超过部分在界面上不存在。
    现在：只读一个任务的全部 tasks 行 → 按 document_id 合并成"唯一文件" → 按唯一文件切页。
    默认每页 200 个唯一文件；total_files / total_msgs 是整任务的真实数，前端据此显示"第 x/y 页"。
    """
    try:
        jid = int(jid)
    except Exception:
        return {"error": "jid 非法"}
    try:
        page = max(1, int(page or 1))
    except Exception:
        page = 1
    try:
        size = int(size or _DETAIL_PAGE)
    except Exception:
        size = _DETAIL_PAGE
    size = max(1, min(size, 500))

    import sqlite3 as _sqlite3

    _ROW_CAP = 30000          # 单个任务最多读这么多条消息，防超大任务把内存/响应拖爆
    conn = _download_db_conn()
    conn.row_factory = _sqlite3.Row
    try:
        jrow = conn.execute(
            "SELECT status, source, type, tag FROM jobs WHERE jid=?", (jid,)
        ).fetchone()
        total_rows = conn.execute("SELECT COUNT(*) FROM tasks WHERE jid=?", (jid,)).fetchone()[0]
        rows = conn.execute("""
            SELECT t.file_name, t.document_id, t.file_size, t.status, t.jid,
                   t.chat_id, t.chat_name, t.msg_id, t.updated_at,
                   COALESCE(t.source_id, '') AS source_id,
                   COALESCE(t.downloaded_bytes, 0) AS dl_bytes,
                   COALESCE(j.source, '') AS source,
                   COALESCE(j.type, '') AS jtype,
                   COALESCE(j.tag, '') AS jtag,
                   j.status AS jstatus
            FROM tasks t LEFT JOIN jobs j ON t.jid = j.jid
            WHERE t.jid = ?
            ORDER BY t.tid DESC
            LIMIT ?
        """, (jid, _ROW_CAP)).fetchall()
    finally:
        conn.close()

    g = _job_template()
    g["jid"] = jid
    if jrow is not None:
        g["jstatus"] = jrow["status"]
        g["source"] = jrow["source"] or ""
        g["type"] = jrow["type"] or ""
        g["jtag"] = jrow["tag"] or ""
    for r in rows:
        _add_job_row(g, r, cap=0)           # 明细不设条数上限，翻页交给前端

    # 大任务只对前 2000 个唯一文件做"盘上是否已有"探测，避免几千次 stat 把 NAS 拖慢
    _group_job_files(g, probe_disk=(len(g["files"]) <= 2000))
    uniq = [f for f in g["files"] if f.get("canon") is not False]

    total_files = len(uniq)
    total_msgs = len(g["files"])
    pages = max(1, (total_files + size - 1) // size)
    if page > pages:
        page = pages
    start = (page - 1) * size
    return {
        "jid": jid, "page": page, "size": size, "pages": pages,
        "total_files": total_files, "total_msgs": total_msgs,
        "dup_total": g.get("dup_total", 0), "start_index": start,
        "row_cap": _ROW_CAP, "rows_read": len(rows), "truncated": total_rows > len(rows),
        "files": uniq[start:start + size],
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
    """⏹ 停止任务：jobs.status → JOB_PAUSED，并投递 download_stop 让引擎真正中断当前文件"""
    jid = int(body.get("jid") or 0)
    if not jid:
        return {"error": "缺少 jid"}
    job = get_job(jid)
    if not job:
        return {"error": f"任务 #{jid} 不存在"}
    # [FIX-20261228-E3] 已暂停再点停止：算幂等成功，不再回"不可停止（状态已结束）"
    #   旧文案把"已暂停"说成"已结束"，用户刚停完手抖点第二次就弹红字，误以为坏了。
    if job["status"] == JOB_PAUSED:
        return {"ok": True, "task_id": jid, "already": True,
                "msg": f"⏸ 任务 #{jid} 已经是暂停状态（点「继续」可接着下）"}
    if job["status"] in (JOB_DONE, JOB_CANCELLED):
        return {"error": f"任务 #{jid} 已{'完成' if job['status'] == JOB_DONE else '取消'}，无需停止"}
    update_job_status(jid, JOB_PAUSED)
    ok = _notify_ctrl(jid, "stop")
    return {"ok": True, "task_id": jid,
            "msg": (f"⏸ 任务 #{jid} 已暂停（正在中断当前文件）" if ok
                    else f"⏸ 任务 #{jid} 已置暂停（引擎未响应，最多 5 秒后生效）")}


def post_continue(body):
    """▶️ 继续任务：投递 download_continue → 与 bot /dl_continue 同一执行器。

    不在网页里自己改库+起协程：那会跟命令各起一条 run_job，抢同一个 jid。
    执行器内部会置 JOB_PENDING 并 start_run_job（有清单就续下已登记，没清单才扫描）。
    """
    jid = int(body.get("jid") or 0)
    if not jid:
        return {"error": "缺少 jid"}
    job = get_job(jid)
    if not job:
        return {"error": f"任务 #{jid} 不存在"}
    if job["status"] == JOB_DONE:
        return {"error": f"任务 #{jid} 已完成，无需继续"}
    if job["status"] in _JOB_ACTIVE:
        # 防连点/防与命令同时触发造成双跑：已在跑就拒绝
        return {"error": f"任务 #{jid} 正在运行中（{status_text(job['status'])}），不需要继续"}
    if job["status"] == JOB_CANCELLED:
        return {"error": f"任务 #{jid} 已取消，请用「重试」"}
    ok = _notify_ctrl(jid, "continue")
    return {"ok": True, "task_id": jid,
            "msg": (f"▶️ 任务 #{jid} 已提交继续，稍后从断点接着下" if ok
                    else f"❌ 任务 #{jid} 继续请求投递失败，请到 Telegram 发 /dl_continue #{jid}")}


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
    """⚡ 批量任务操作：body={action: stop|continue|retry|delete, jids:[...]} 逐个执行"""
    action = (body.get("action") or "").strip()
    jids = body.get("jids") or []
    if action not in ("stop", "continue", "retry", "delete"):
        return {"error": "未知批量操作，应为 stop/continue/retry/delete"}
    if not isinstance(jids, list) or not jids:
        return {"error": "缺少 jids（任务号数组）"}
    runner = {"stop": post_stop, "continue": post_continue,
              "retry": post_retry, "delete": post_delete}[action]
    results, ok = [], 0
    for jid in jids:
        try:
            r = runner({"jid": jid})
            results.append({"jid": jid, "ok": bool(r.get("ok")), "msg": r.get("msg") or r.get("error")})
            if r.get("ok"): ok += 1
        except Exception as e:
            results.append({"jid": jid, "ok": False, "msg": f"err:{type(e).__name__}:{e}"})
    label = {"stop": "停止", "continue": "继续", "retry": "重试", "delete": "删除"}[action]
    return {"ok": True, "action": action, "success": ok, "total": len(jids),
            "results": results, "msg": f"{label}完成：成功 {ok}/{len(jids)}"}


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
