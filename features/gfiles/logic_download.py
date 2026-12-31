# -*- coding: utf-8 -*-
"""逻辑1：下载任务 — download_tasks.db 读取（/api/data）+ 任务操作（停止/重试/删除）"""
from collections import defaultdict
import logging
import os
import re
import time

logger = logging.getLogger(__name__)

from features.gfiles.shared_db import query_download_db, query_db, TASK_DONE, TASK_FAILED

# 下载任务库（core.database，download_tasks.db）—— 任务操作写库
from core.database import (
    DOWNLOAD_DIR, DB_PATH as DOWNLOAD_DB_PATH, JOB_DONE, JOB_PAUSED, JOB_PENDING, JOB_CANCELLED,
    JOB_SCANNING, JOB_WAIT_DL, JOB_DOWNLOADING, JOB_LISTENING,
    TASK_DOWNLOADING, TASK_PENDING, TASK_SKIPPED, TASK_DUP_SKIP, _db_conn as _download_db_conn,
    _now, delete_job, get_job, update_job_status, status_text, format_speed, format_size,
    derive_job_mode, derive_media_text, JOB_MODE_TEXT,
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


# ===== [v5-20261230] 下载姿态：详情页要看"现在几个并行、这个文件几个分块、单块限速多少、
#   本情况持续多久、撞了几次/休息了几次（升降档事件流）"
#   数据源只有一个：core.flood_guard.GUARD（闸的真身），这里只做读，不改闸。
#   速度假活也在这里修：文件在休息/账号静默时，页面不能再显示"下载中 4.0MB/s"（实际 0 字节增长）。
def _job_pose(rt):
    """按 job_runtime 里的 guard_key 读出这个任务当前的下载姿态；读不到返回 None"""
    try:
        gk = (rt or {}).get("guard_key")
        if not gk:
            return None
        from core.flood_guard import GUARD as _G
        import core.download_engine as _de
        max_files = int(getattr(_de, "DL_MAX_CONCURRENT", 1) or 1)
        st = _G.state(gk, max_files=max_files)
        if not st:
            return None
        st["chunk_kb"] = int(getattr(_de, "DL_CHUNK_SPEED_KB", 0) or 0)
        st["chunk_text"] = ("不限速" if st["chunk_kb"] <= 0
                            else f"{st['chunk_kb']} KB/s · 单块")
        st["guard_on"] = bool(getattr(_de, "DL_FLOOD_GUARD_ENABLED", True))
        st["adapt_on"] = bool(getattr(_de, "DL_ADAPT_ENABLED", True))
        st["parts_total"] = int((rt or {}).get("parts_total") or 0)
        return st
    except Exception:
        return None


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
        # [2026-12-30] 跳过拆成两本账：源文件失效(gone) / 去重跳过(dup_skip)。
        #   旧实现混成一个 skipped，结果列只能写"N 个已删除（源文件失效）"，把去重跳过也说成失效。
        "gone": 0, "dup_skip": 0,
        # [2026-12-30] 唯一文件口径的计数（结果列分子分母统一用它，不再拿文件数除消息数）
        "uniq_done": 0, "uniq_skip": 0,
        "files": [], "cur_file": "", "cur_size": 0, "cur_downloaded": 0,
        # [2026-12-30] 任务条件（/xzrw 显示"这任务是干嘛的"）
        "mode": "", "filter_text": "", "created_at": "",
        "scan_scanned": 0, "scan_total": 0, "scan_identified": 0,
    }


def _job_cond(g):
    """[2026-12-30] 生成任务条件的展示字段（列表小字 + 详情「任务条件」卡共用一份口径）

    数据来源优先级：jobs.mode / jobs.filter_text（新任务落库）→ 按 jobs.tag 反推（旧任务也有）。
    反推不编造：tag 就是下发时链接之后的原始条件串；实在没有（更早的任务）才留空。
    """
    mode = (g.get("mode") or derive_job_mode(g.get("type"), g.get("jtag")) or "").strip()
    ftext = (g.get("filter_text") or "").strip() or (g.get("jtag") or "").strip()
    if mode == "ids" and ftext.startswith("ids:"):
        ftext = ftext[4:].strip()

    mode_text = JOB_MODE_TEXT.get(mode, mode)
    if mode == "ids":
        media_text = "按消息原样（不受类型词限制）"
        cond_raw = ftext
    elif mode in ("auto", "watch", "web"):
        media_text = ""
        cond_raw = ""
    else:
        media_text = derive_media_text(ftext or g.get("jtag") or "")
        cond_raw = ftext

    # 一句话摘要（列表来源格下面那行灰字）
    parts = []
    if mode == "all":
        parts.append("从最早一条扫到最新")
    elif mode == "ids":
        parts.append("消息 ID：" + (ftext or "—"))
    elif mode in ("auto", "watch", "web"):
        parts.append("规则见转发/监听设置")
    elif cond_raw:
        parts.append(cond_raw)
    if media_text and mode != "ids":
        parts.append(media_text)
    cond_text = " · ".join(parts)

    # 扫描范围（只有真扫过才有数，不猜）
    scanned = g.get("scan_scanned") or 0
    tot = g.get("scan_total") or 0
    ident = g.get("scan_identified") or 0
    scan_desc = ""
    if tot:
        scan_desc = "已扫描 %d/%d 条 · 命中 %d 个媒体" % (scanned, tot, ident)
    elif mode == "latest":
        try:
            scan_desc = "目标：最新 %d 条" % int(ftext.lower().split("latest:")[1].split()[0])
        except Exception:
            scan_desc = "目标：最新 N 条"

    return {
        "mode": mode,
        "mode_text": mode_text,
        "cond_text": cond_text,
        "cond_raw": cond_raw,
        "media_text": media_text,
        "scan_desc": scan_desc,
        "created_at": g.get("created_at") or "",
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
    # [2026-12-30] 任务级条件列（每行的 job 字段相同，直接覆盖即可）
    g["mode"] = r["jmode"] or g["mode"]
    g["filter_text"] = r["jfilter"] or ""
    g["created_at"] = r["jcreated"] or g["created_at"]
    g["scan_scanned"] = r["jscan_scanned"] or 0
    g["scan_total"] = r["jscan_total"] or 0
    g["scan_identified"] = r["jscan_identified"] or 0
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
    elif st == TASK_SKIPPED:
        # [2026-12-30] 源文件失效与去重跳过分开记，结果列才能写清"哪个失效、哪个只是重复"
        g["gone"] += 1
        g["skipped"] += 1
    elif st == TASK_DUP_SKIP:
        g["dup_skip"] += 1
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
    # [2026-12-30] 唯一文件口径的完成/跳过数（代表行状态）：结果列分子分母同口径
    g["uniq_done"] = sum(1 for f in files if f.get("canon") and f["st"] == TASK_DONE)
    g["uniq_skip"] = sum(1 for f in files if f.get("canon") and f["st"] in (TASK_SKIPPED, TASK_DUP_SKIP))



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
                       j.status AS jstatus,
                       COALESCE(j.mode, '') AS jmode,
                       COALESCE(j.filter_text, '') AS jfilter,
                       COALESCE(j.created_at, '') AS jcreated,
                       COALESCE(j.scan_scanned, 0) AS jscan_scanned,
                       COALESCE(j.scan_total, 0) AS jscan_total,
                       COALESCE(j.scan_identified, 0) AS jscan_identified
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
        # 结果文本（[2026-12-30] 改由 jobs.status 驱动，见 _make_result）
        res = _make_result(g)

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
        # [v5-20261230] 下载姿态（读闸的实时状态）+ 速度假活修正
        #   实测：文件在"1 块仍撞 → 休息 600s"期间，库里 jstatus 还是 3(下载中)，
        #   rt["speed"] 还是休息前的 4.0MB/s，页面照旧显示"⚡ 下载中 4.0 MB/s"，
        #   而 cur_downloaded 60 秒一个字节没涨 → 用户以为在下载，其实在等。
        pose = _job_pose(rt) if jstatus == JOB_DOWNLOADING else None
        if pose and pose.get("state") in ("rest", "quiet"):
            speed = 0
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
            # [2026-12-30] 跳过拆账 + 唯一文件口径计数（结果列/进度条都按这个算，别再拿文件数除消息数）
            "gone": g["gone"],
            "dup_skip": g["dup_skip"],
            "uniq_done": g.get("uniq_done", 0),
            "uniq_skip": g.get("uniq_skip", 0),
            "pending": g["pending"],
            "downloading": g["downloading"],
            "size": g["size"],
            "pending_size": g["pending_size"],
            "speed": speed,
            "speed_text": format_speed(speed) if speed > 0 else "",
            "pose": pose,
            "waits": int(pose.get("pieces_wait") or 0) if pose else 0,
            "wait_text": (pose.get("state_text") if pose else "") or "",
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
            **_job_cond(g),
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
                    # [2026-12-30] 监听任务的条件展示（没有文件行，也照样看得出这是什么任务）
                    "mode": "watch", "mode_text": JOB_MODE_TEXT.get("watch", ""),
                    "cond_text": "持续监听该群新内容，自动下载", "cond_raw": "",
                    "media_text": "", "scan_desc": "", "created_at": "",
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
        # [v7-20261231] 控制条要常驻：把全局下载规则一起带回去，没任务时也能显示/可调
        "rule": _rule_now(),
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
                   j.status AS jstatus,
                   COALESCE(j.mode, '') AS jmode,
                   COALESCE(j.filter_text, '') AS jfilter,
                   COALESCE(j.created_at, '') AS jcreated,
                   COALESCE(j.scan_scanned, 0) AS jscan_scanned,
                   COALESCE(j.scan_total, 0) AS jscan_total,
                   COALESCE(j.scan_identified, 0) AS jscan_identified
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


def _make_result(g):
    """[2026-12-30] 生成结果列文本：句式由任务真状态（jobs.status）驱动，数字统一按"唯一文件"口径。

    旧实现按文件聚合反推 status，再用 done/total（文件数 / 消息数）拼出"83/91"：
    任务明明已完成(4)，因为 83≠91 掉进"等待下载"分支，用户看到"已完成的任务还在等待下载"。
    现在：jobs.status 决定说哪句话；分子分母同口径（唯一文件），消息数和重复数只作补充。
    """
    js = g.get("jstatus")
    uniq_total = g.get("uniq_total") or 0
    done = g.get("uniq_done") if uniq_total else g["done"]
    gone = g.get("gone") or 0
    dup_skip = g.get("dup_skip") or 0
    skip_total = gone + dup_skip
    failed = g["failed"]
    msg_total = g.get("msg_total") or g["total"]
    dup_msg = g.get("dup_total") or 0
    prog = f"（{done}/{uniq_total} 个文件）" if uniq_total else ""
    # 跳过原因的括号：只在真有该原因时才写，避免出现"源文件失效 0"
    if gone and dup_skip:
        skip_note = f"（源文件失效 {gone} / 重复 {dup_skip}）"
    elif gone:
        skip_note = f"（源文件失效 {gone}）"
    elif dup_skip:
        skip_note = f"（重复 {dup_skip}）"
    else:
        skip_note = ""

    if js == JOB_DONE:
        if not uniq_total:
            return "✅ 已完成（无文件记录）"
        if done == 0 and skip_total:
            return f"✅ 已完成：共 {uniq_total} 个文件全部跳过{skip_note}"
        parts = [f"✅ 已完成：下好 {done} 个文件"]
        if skip_total:
            parts.append(f"跳过 {skip_total} 条{skip_note}")
        if failed:
            parts.append(f"❌ {failed} 个失败")
        if dup_msg:
            parts.append(f"消息 {msg_total} 条（{dup_msg} 条重复已合并）")
        return " · ".join(parts)

    if js == JOB_DOWNLOADING:
        base = f"正在下载：{g['cur_file'] or '-'}"
        return base + prog

    if js == JOB_WAIT_DL:
        return ("⏳ 等待下载" + prog) if uniq_total else "⏳ 等待下载（还没扫出文件）"

    if js == JOB_SCANNING:
        sc = g.get("scan_scanned") or 0
        tt = g.get("scan_total") or 0
        idn = g.get("scan_identified") or 0
        head = f"已扫 {sc}/{tt} 条" if tt else f"已扫 {sc} 条"
        return f"🔍 正在扫描频道：{head} · 命中 {idn} 个媒体"

    if js == JOB_PAUSED:
        return "⏸ 已暂停" + prog + (f"，已下 {done} 个保留在盘上" if done else "")

    if js == JOB_CANCELLED:
        return ("⛔ 已取消" + (f"，已下 {done} 个保留在盘上" if done else ""))

    if js == JOB_LISTENING:
        return (f"🔁 监听中，已收 {done} 个文件" if done else "🔁 监听中，有新内容就自动下载")

    if js == JOB_PENDING:
        return "⏳ 排队中，等前一个任务下完就开工"

    # ---- jobs 没有这行（老数据/刚建未落库）：退回按文件聚合反推，保证不空白 ----
    if g["downloading"] > 0:
        return f"正在下载：{g['cur_file'] or '-'}" + prog
    if uniq_total and done + skip_total >= uniq_total:
        return f"✅ 已处理完：下好 {done} 个文件" + (f" · 跳过 {skip_total} 条" if skip_total else "")
    if failed:
        return f"❌ {failed} 个失败（已下好 {done} 个）"
    if g["total"] == 0:
        return "（无文件记录）"
    if done:
        return "⏳ 等待下载" + prog
    return "⏳ 排队中..."


# ===================== 任务操作（web POST 接口） =====================
# [v7-20261231] 下载控制条：手点＝永久改规则（写回配置并落盘），自动升降档不写回。
_RULE_MIN_PARTS, _RULE_MAX_PARTS = 1, 8


def _rule_now():
    """读当前全局下载规则（并行文件数 / 最多分块 / 单块限速 / 忽略撞墙）。"""
    d = {"max_conc": 1, "max_parts": 4, "start_parts": 4, "chunk_kb": 0, "ignore": False}
    try:
        from core.config_store import ConfigStore
        cur = ConfigStore().read_merged()

        def _i(k, dft):
            try:
                return int(str(cur.get(k, "") or "").strip())
            except Exception:
                return dft
        d["max_conc"] = max(1, _i("DL_MAX_CONCURRENT", 1))
        d["max_parts"] = max(_RULE_MIN_PARTS, min(_RULE_MAX_PARTS, _i("DL_ADAPT_MAX_PARTS", 4)))
        d["start_parts"] = max(_RULE_MIN_PARTS, min(_RULE_MAX_PARTS, _i("DL_CHUNK_PARTS", 4)))
        v = _i("DL_CHUNK_SPEED_KB", 0)
        d["chunk_kb"] = v if v > 0 else 0
        d["ignore"] = str(cur.get("DL_IGNORE_FLOOD", "") or "").strip().lower() in ("1", "true", "yes", "on")
    except Exception:
        pass
    return d


def _rule_save(values):
    """把规则写回配置（永久生效）：save + 热更新。返回 (ok, err)。"""
    try:
        from core.config_store import ConfigStore
        from core.config_runtime import refresh_all
        res = ConfigStore().save({k: str(v) for k, v in values.items()})
        if not res.get("ok"):
            err = "；".join(f"{e['key']}: {e['reason']}" for e in res.get("errors", []))
            return False, (err or "保存被拒绝")
        try:
            refresh_all("下载控制条改规则")
        except Exception as e:
            logger.warning(f"规则热更新失败（值已保存）: {e}")
        # 顺手把闸的内存参数同步一份，避免要等下一次 refresh 才生效
        try:
            from core.flood_guard import GUARD as _G
            if "DL_ADAPT_MAX_PARTS" in values:
                _G.configure(max_parts=int(values["DL_ADAPT_MAX_PARTS"]))
        except Exception:
            pass
        return True, ""
    except Exception as e:
        return False, str(e)


def post_pose_rule(body):
    """[v7e-20261231] 控制条上的规则输入：并行文件数 / 最多分块（切几段的天花板） / 单块限速 / 起始块数。
    body: {"max_conc":1,"max_parts":8,"start_parts":4,"chunk_kb":500}（都可缺省，缺省=不改）
    单块限速 0 = 不限速。并行文件数改了要重启才生效（引擎按启动时的信号量跑）。"""
    body = body or {}
    cur = _rule_now()
    vals, notes = {}, []
    try:
        if body.get("max_parts") not in (None, ""):
            v = max(_RULE_MIN_PARTS, min(_RULE_MAX_PARTS, int(body["max_parts"])))
            vals["DL_ADAPT_MAX_PARTS"] = v
            if v != cur["max_parts"]:
                notes.append(f"最多 {v} 块（天花板 / 切几段，下一个文件起生效）")
    except Exception:
        return {"error": "最多分块要给 1~8 的整数"}
    try:
        if body.get("start_parts") not in (None, ""):
            v = max(_RULE_MIN_PARTS, min(_RULE_MAX_PARTS, int(body["start_parts"])))
            vals["DL_CHUNK_PARTS"] = v
            if v != cur["start_parts"]:
                notes.append(f"开局用 {v} 块并发（下一个文件起生效）")
                if v > cur["max_parts"]:
                    notes.append(f"注意天花板只有 {cur['max_parts']} 块，实际开局按 {cur['max_parts']} 跑，要更多先把「最多」调上去")
    except Exception:
        return {"error": "使用块数要给 1~8 的整数"}
    try:
        if body.get("chunk_kb") not in (None, ""):
            v = int(body["chunk_kb"])
            v = 0 if v <= 0 else min(v, 5000)
            vals["DL_CHUNK_SPEED_KB"] = v
            if v != cur["chunk_kb"]:
                notes.append("单块不限速" if v == 0 else f"单块限速 {v} KB/s（立刻按新值跑）")
    except Exception:
        return {"error": "单块限速要给 0~5000 的整数（0=不限速）"}
    try:
        if body.get("max_conc") not in (None, ""):
            v = max(1, min(20, int(body["max_conc"])))
            vals["DL_MAX_CONCURRENT"] = v
            if v != cur["max_conc"]:
                notes.append(f"同时下 {v} 个文件（需重启容器才生效）")
    except Exception:
        return {"error": "并行文件数要给 1~20 的整数"}
    if not vals:
        return {"ok": True, "rule": cur, "msg": "没有改动"}
    ok, err = _rule_save(vals)
    if not ok:
        return {"error": f"规则没存上：{err}"}
    new = _rule_now()
    return {"ok": True, "rule": new, "changed": list(vals),
            "msg": "✅ 规则已保存（永久生效）：" + "、".join(notes) if notes else "✅ 规则已保存（无变化）"}


def post_pose_parts(body):
    """[v7c-20261231] 手动加/减分块 —— 两层分开，互不污染。

    body: {"jid": 23, "action": "up"|"down"}（针对正在下的文件 → 只改这个文件的档位）
          不带 key/jid 或本任务还没起文件（列表上没在下的）→ 直接改全局「最多分块」上限。
    有文件在跑时只动闸里的档位（本文件立刻响应），**不写回** DL_ADAPT_MAX_PARTS；
    全局上限只由「最多」输入框、或没任务时点 ± 来改 —— 否则自动升档会被手动锁死。
    """
    body = body or {}
    jid = int(body.get("jid") or 0)
    key = (body.get("key") or "").strip()
    action = (body.get("action") or "").strip()
    try:
        target = int(body.get("set")) if body.get("set") not in (None, "") else None
    except Exception:
        target = None
    rule = _rule_now()

    if not key and jid:
        try:
            from core.download_engine import job_runtime as _rt_map
            key = ((_rt_map or {}).get(jid) or {}).get("guard_key") or ""
        except Exception:
            key = ""

    # ---- 没有在下的文件 ----
    if not key:
        # 在某个任务行上点 ±，但它这会儿没在下（排队/暂停/已完成）：
        # 不能顺手去改全局上限，否则等于偷偷动了所有人的默认。
        if jid:
            return {"ok": False, "jid": jid, "rule_max": rule["max_parts"],
                    "error": f"任务 #{jid} 现在没在下（排队 / 暂停 / 已完成），分块只能在它真正下载时调"}
        old = rule["max_parts"]
        if target is not None:
            new = max(_RULE_MIN_PARTS, min(_RULE_MAX_PARTS, target))
        elif action == "up":
            new = min(_RULE_MAX_PARTS, old + 1)
        elif action == "down":
            new = max(_RULE_MIN_PARTS, old - 1)
        else:
            return {"error": "动作只支持 up / down / set"}
        if new == old:
            return {"ok": True, "parts": old, "parts_max": old, "rule_max": old,
                    "msg": (f"已经是最多 {_RULE_MAX_PARTS} 块，加不上去了" if action == "up"
                            else "已经是最少 1 块，减不下去了")}
        ok, err = _rule_save({"DL_ADAPT_MAX_PARTS": new})
        if not ok:
            return {"error": f"规则没存上：{err}"}
        return {"ok": True, "parts": new, "parts_max": new, "rule_max": new, "global_only": True,
                "msg": f"🖐 全局规则已改成最多 {new} 块（没有在下的文件，下一个文件按这个跑）"}

    # ---- 有正在下的文件：只改这个文件此刻的档位，绝不写回全局上限 ----
    # [v7c-20261231] 用户纠正：± 是"这个文件现在开几路"，不是"最多允许几路"。
    #   旧写法把结果写回 DL_ADAPT_MAX_PARTS，等于把天花板一起拧低（降到 2 之后
    #   自动升档永远升不过 2），自动调节被手动锁死。现在档位与上限彻底分开：
    #   ± 动档位，上限只由「最多」输入框 / 没任务时点 ± 来改。
    try:
        from core.flood_guard import GUARD as _G
        r = _G.manual(key, action=action, target=target)
    except Exception as e:
        return {"error": f"手动调分块失败：{e}"}
    r["ok"] = True
    r["key"] = key
    cur_parts, cur_cap = int(r.get("parts") or 0), int(r.get("parts_max") or 0)
    r["rule_max"] = rule["max_parts"]
    r["scoped"] = "job"
    note = (f"；本文件已到顶 {cur_cap} 块（开局按上限定的段数），要更多请改上面的「最多」，下一个文件生效"
            if cur_parts >= cur_cap else f"；全局上限 {rule['max_parts']} 块没动")
    r["msg"] = (r.get("msg") or "") + note
    return r


def post_pose_ignore(body):
    """[v7-20261231] 开关「忽略撞墙」—— 全局规则，手点＝永久改。

    body: {"on": true|false}（带不带 jid 都一样，改的是规则本身）
    开了：撞了不降档、不给账号静默、不歇长觉，只短退避 5~20s 接着拉，撞墙次数照记。
    关：回到自动阶梯。写回配置 DL_IGNORE_FLOOD 落盘，重启仍生效。
    """
    body = body or {}
    on = bool(body.get("on", True))
    try:
        from core.flood_guard import GUARD as _G
        _G.set_global_ignore(on)
    except Exception as e:
        return {"error": f"开关忽略撞墙失败：{e}"}
    ok, err = _rule_save({"DL_IGNORE_FLOOD": "true" if on else "false"})
    if not ok:
        return {"error": f"规则没存上：{err}"}
    return {"ok": True, "ignore": on, "rule": _rule_now(),
            "msg": ("🚫 已开启「忽略撞墙」：以后所有文件撞了都不降档/不静默/不歇长觉，缓一下接着拉（永久生效）"
                    if on else "↩ 已关闭「忽略撞墙」：回到自动阶梯（撞了会降档/休息）")}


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
