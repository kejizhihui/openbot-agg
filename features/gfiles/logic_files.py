# -*- coding: utf-8 -*-
"""逻辑2：群文件查询扫描 — 群列表 / 文件分页 / 扫描 / 统计 / 下载请求"""
import logging
logger = logging.getLogger(__name__)

from collections import defaultdict

from features.gfiles.shared_db import query_cache_db, query_db, _has_media_type_col, _has_grouped_id_col, _ext_cond, _IMG_EXT, _VID_EXT, _AUD_EXT
from features.gfiles.logic_download import load_data
from features.gfiles import group_browse

import os
# 下载数据目录：统一用 core.database.DATA_DIR
from core.database import DATA_DIR as _DL_DIR


def get_groups():
    """全部群列表（分类统计/扫描状态/Telegram 统计）"""
    d = load_data()
    # 批量统计各群已扫描文件的分类数（一次 SQL CASE WHEN，避免 425 个群逐个查）
    # 分类：图片 / 视频 / 音频 / 文件（其它）
    type_stats = {}
    use_mt = _has_media_type_col()
    _tstats_sql = ("""
            SELECT chat_id,
              SUM(CASE WHEN media_type='photo' THEN 1 ELSE 0 END) AS photo,
              SUM(CASE WHEN media_type='video' THEN 1 ELSE 0 END) AS video,
              SUM(CASE WHEN media_type='audio' THEN 1 ELSE 0 END) AS audio,
              COUNT(*) AS total,
              SUM(CASE WHEN invalid=1 THEN 1 ELSE 0 END) AS invalid
            FROM group_files WHERE invalid=0 GROUP BY chat_id
        """ if use_mt else """
            SELECT chat_id,
              SUM(CASE WHEN LOWER(file_name) LIKE '%.jpg' OR LOWER(file_name) LIKE '%.jpeg' OR LOWER(file_name) LIKE '%.png'
                OR LOWER(file_name) LIKE '%.gif' OR LOWER(file_name) LIKE '%.webp' OR LOWER(file_name) LIKE '%.bmp'
                OR LOWER(file_name) LIKE '%.svg' OR LOWER(file_name) LIKE '%.heic' OR LOWER(file_name) LIKE '%.ico'
                OR LOWER(file_name) LIKE '%.tiff' THEN 1 ELSE 0 END) AS photo,
              SUM(CASE WHEN LOWER(file_name) LIKE '%.mp4' OR LOWER(file_name) LIKE '%.mkv' OR LOWER(file_name) LIKE '%.avi'
                OR LOWER(file_name) LIKE '%.mov' OR LOWER(file_name) LIKE '%.wmv' OR LOWER(file_name) LIKE '%.flv'
                OR LOWER(file_name) LIKE '%.webm' OR LOWER(file_name) LIKE '%.m4v' OR LOWER(file_name) LIKE '%.mpg'
                OR LOWER(file_name) LIKE '%.mpeg' OR LOWER(file_name) LIKE '%.3gp' OR LOWER(file_name) LIKE '%.ts'
                OR LOWER(file_name) LIKE '%.rmvb' THEN 1 ELSE 0 END) AS video,
              SUM(CASE WHEN LOWER(file_name) LIKE '%.mp3' OR LOWER(file_name) LIKE '%.wav' OR LOWER(file_name) LIKE '%.flac'
                OR LOWER(file_name) LIKE '%.aac' OR LOWER(file_name) LIKE '%.ogg' OR LOWER(file_name) LIKE '%.wma'
                OR LOWER(file_name) LIKE '%.m4a' OR LOWER(file_name) LIKE '%.ape' OR LOWER(file_name) LIKE '%.opus'
                THEN 1 ELSE 0 END) AS audio,
              COUNT(*) AS total,
              SUM(CASE WHEN invalid=1 THEN 1 ELSE 0 END) AS invalid
            FROM group_files WHERE invalid=0 GROUP BY chat_id
        """)
    try:
        for r in query_cache_db(_tstats_sql):
            type_stats[str(r["chat_id"])] = {
                "photo": r["photo"] or 0, "video": r["video"] or 0,
                "audio": r["audio"] or 0, "other": (r["total"] or 0) - (r["photo"] or 0) - (r["video"] or 0) - (r["audio"] or 0),
                "total": r["total"] or 0,
            }
    except Exception:
        pass
    # 读取我们统计的单群文件数量（group_stats表）
    try:
        from core import media_cache
        sc = media_cache._conn()
        sc.row_factory = sqlite3.Row
        stats = sc.execute("SELECT chat_id, photo, video, audio, file FROM group_stats").fetchall()
        sc.close()
        for s in stats:
            cid = str(s["chat_id"])
            if cid not in type_stats:
                type_stats[cid] = {"photo":0,"video":0,"audio":0,"other":0,"total":0}
            type_stats[cid]["tg_photo"] = s["photo"] or 0
            type_stats[cid]["tg_video"] = s["video"] or 0
            type_stats[cid]["tg_audio"] = s["audio"] or 0
            type_stats[cid]["tg_file"] = s["file"] or 0
    except Exception as e:
        logger.warning(f"读group_stats错误: {e}")
    # 批量查询各群最近一次扫描/统计请求的状态
    req_status = {}
    try:
        for r in query_db("""
            SELECT chat_id, type, status, result FROM web_requests
            WHERE type IN ('scan', 'scan_inc', 'get_count', 'scan_group_stats')
            ORDER BY id DESC
        """):
            sid = str(r["chat_id"])
            if sid not in req_status:
                req_status[sid] = {"type": r["type"], "status": r["status"], "result": r["result"] or ""}
    except Exception:
        pass
    # 批量查询群媒体分类统计（Telegram count 接口，扫描前即可显示）
    tg_stats = {}
    try:
        for r in query_cache_db("SELECT chat_id, photo, video, audio, file FROM group_stats"):
            tg_stats[str(r["chat_id"])] = {
                "photo": r["photo"] or 0, "video": r["video"] or 0,
                "audio": r["audio"] or 0, "file": r["file"] or 0,
            }
    except Exception:
        pass
    # 正在监听的群集合（core download_tasks.db jobs 表：watch 类型 + 监听中状态）
    listening_ids = set()
    listen_settings = {}
    try:
        from core.database import DB_PATH as _CORE_DB, JOB_LISTENING as _JL
        import sqlite3 as _sq
        _c = _sq.connect(_CORE_DB, timeout=30)
        try:
            for _r in _c.execute("SELECT source FROM jobs WHERE type='watch' AND status=?", (_JL,)):
                listening_ids.add(str(_r[0]))
        finally:
            _c.close()
        # 读look.db的转发/下载设置
        _c2 = _sq.connect(os.path.join(_DL_DIR, "look.db"), timeout=30)
        try:
            for _r in _c2.execute("SELECT chat_id, forward_saved, download_local FROM dialogs"):
                listen_settings[str(_r[0])] = {"forward_saved": _r[1] or 0, "download_local": _r[2] or 0}
        finally:
            _c2.close()
    except Exception:
        pass
    seen = {}
    for x in d["dialogs"]:
        # 排除 bot 自己的对话（用户名以 _bot 结尾的用户条目，如 your_bot_username）
        if x["type"] == "用户" and x["name"].lower().endswith("_bot"):
            continue
        sid = str(x["id"])
        ts = type_stats.get(sid, {"photo": 0, "video": 0, "audio": 0, "other": 0, "total": 0})
        rs = req_status.get(sid, {"type": "", "status": -1, "result": ""})
        # 区分扫描请求和统计请求
        scan_status = rs["status"] if rs["type"] in ("scan", "scan_inc", "scan_group_stats") else -1
        count_status = rs["status"] if rs["type"] == "get_count" else -1
        tg = tg_stats.get(sid, None)
        # Telegram 统计（扫描前就有，右侧显示）
        if tg:
            tg_photo, tg_video, tg_audio, tg_file = tg["photo"], tg["video"], tg["audio"], tg["file"]
            has_stats = True
            tg_total = tg_photo + tg_video + tg_audio + tg_file
        else:
            tg_photo, tg_video, tg_audio, tg_file = 0, 0, 0, 0
            has_stats = False
            tg_total = 0
        # 已扫描数量（中间显示进度）
        scanned_count = ts["total"]
        seen[sid] = {
            "id": x["id"], "name": x["name"], "type": x["type"],
            "has_tasks": x["has_tasks"], "files": x["tasks"]["files"] if x["tasks"] else 0,
            "scanned": ts["total"] > 0,
            "has_stats": has_stats,
            "scanned_count": scanned_count,
            "tg_total": tg_total,
            "tg_photo": tg_photo, "tg_video": tg_video, "tg_audio": tg_audio, "tg_file": tg_file,
            "scanned_photo": ts["photo"], "scanned_video": ts["video"],
            "scanned_audio": ts["audio"], "scanned_other": ts["other"],
            "req_status": scan_status, "req_result": rs["result"],
            "req_type": rs["type"],
            "count_status": count_status,
            "listening": sid in listening_ids,
            "forward_saved": listen_settings.get(sid, {}).get("forward_saved", 0),
            "download_local": listen_settings.get(sid, {}).get("download_local", 0),
        }
    groups = sorted(seen.values(), key=lambda x: (x["name"] or "").lower())

    return {"groups": groups}

def _load_group_files(chat_id, page=1, page_size=100, q="", kind="all", sort="", order="desc", search_field="", grouped_id="", all_ids=0, dedup=0):
    """读取某群文件清单（分页 + 搜索 + 类别 + 排序）+ 重复计数/出现序号 + 分类统计 + 请求状态。
    q=搜索关键词；search_field=逗号分隔的搜索字段（name/doc/msg/chat/tag，空或 all=全部字段）；
    kind=all/photo/video/audio/other；sort=size/dup（dup=重复多的排前面）；order=asc/desc。
    grouped_id=媒体组ID：传入时返回该群该组全部文件（跨页聚合勾选用，不分页）。
    all_ids=1：返回当前筛选条件下全部有效文件的 msg_id 列表（不受分页限制，用于全选全部）。
    dedup=1：返回按 document_id 去重后的 msg_id 列表（保留最早一条，用于去除重复）。"""
    gid = (grouped_id or "").strip()
    if gid:
        # 聚合勾选：按 grouped_id 返回整组文件（不受分页限制）
        rows = []
        try:
            rows = query_cache_db(
                "SELECT file_name, document_id, file_size, msg_id, chat_id, chat_name, invalid, media_type, hashtag, grouped_id "
                "FROM group_files WHERE chat_id=? AND CAST(grouped_id AS TEXT)=? AND invalid=0 ORDER BY msg_id ASC",
                (chat_id, gid),
            )
        except Exception:
            rows = []
        files = [{
            "name": r["file_name"] or "",
            "doc_id": r["document_id"] or "",
            "size": r["file_size"] or 0,
            "msg_id": r["msg_id"],
            "count": 0,
            "ord": 1,
            "chat_id": r["chat_id"],
            "chat_name": r["chat_name"] or "",
            "invalid": r["invalid"] or 0,
            "media_type": r["media_type"] if "media_type" in r.keys() else "",
            "hashtag": r["hashtag"] if "hashtag" in r.keys() else "",
            "grouped_id": str(r["grouped_id"]) if r["grouped_id"] is not None else "",
        } for r in rows]
        return {"files": files, "total": len(files), "stats": {"photo": 0, "video": 0, "audio": 0, "other": 0, "invalid": 0}, "grouped_id": gid}

    page = max(1, int(page or 1))
    page_size = min(500, max(10, int(page_size or 100)))
    offset = (page - 1) * page_size
    q = (q or "").strip()
    kind = (kind or "all").strip() or "all"
    order = "ASC" if str(order).lower() == "asc" else "DESC"

    # 1. 搜索 + 类别 → WHERE 片段（v1.2 分类统一用 media_type；旧库降级扩展名）
    conds = ["chat_id=?"]
    params = [chat_id]
    use_mt = _has_media_type_col()
    if q:
        like = "%%%s%%" % q
        # search_field: 逗号分隔字段（name/doc/msg/chat/tag），空或 all=全部字段
        fmap = {
            "name": "file_name",
            "doc": "document_id",
            "msg": "CAST(msg_id AS TEXT)",
            "chat": "CAST(chat_id AS TEXT)",
            "tag": "hashtag",
        }
        fields = [f.strip() for f in str(search_field).split(",") if f.strip()]
        if not fields or "all" in fields:
            active = ["name", "doc", "msg", "chat", "tag"]
        else:
            active = [f for f in fields if f in fmap]
        if not active:
            active = ["name", "doc", "msg", "chat", "tag"]
        ors = " OR ".join("%s LIKE ?" % fmap[f] for f in active)
        conds.append("(%s)" % ors)
        params.extend([like] * len(active))
    if kind == "photo":
        conds.append("media_type='photo'" if use_mt else "(%s)" % _ext_cond(_IMG_EXT))
    elif kind == "video":
        conds.append("media_type='video'" if use_mt else "(%s)" % _ext_cond(_VID_EXT))
    elif kind == "audio":
        conds.append("media_type='audio'" if use_mt else "(%s)" % _ext_cond(_AUD_EXT))
    elif kind == "other":
        conds.append("invalid=0 AND (media_type IN ('document',''))" if use_mt else
                     "invalid=0 AND (NOT (%s) AND NOT (%s) AND NOT (%s))" % (_ext_cond(_IMG_EXT), _ext_cond(_VID_EXT), _ext_cond(_AUD_EXT)))
    elif kind == "invalid":
        conds.append("invalid=1")
    where = " AND ".join(conds)

    # all_ids=1：返回当前筛选条件下全部有效文件的 msg_id 列表（不受分页限制）
    if str(all_ids) == "1":
        try:
            rows = query_cache_db("SELECT msg_id FROM group_files WHERE %s ORDER BY msg_id DESC" % where, params)
            ids = [r["msg_id"] for r in rows if r["msg_id"]]
            return {"all_ids": ids, "total": len(ids)}
        except Exception as e:
            return {"error": "全选查询失败: %s" % e}
    # dedup=1：返回按 document_id 去重后的 msg_id 列表（保留最早一条）
    if str(dedup) == "1":
        try:
            rows = query_cache_db(
                "SELECT msg_id, document_id, ROW_NUMBER() OVER (PARTITION BY document_id ORDER BY msg_id ASC) AS ord "
                "FROM group_files WHERE %s AND document_id != ''" % where, params)
            keep = [r["msg_id"] for r in rows if r["ord"] == 1]
            # 无 document_id 的文件也保留（不参与去重）
            rows2 = query_cache_db(
                "SELECT msg_id FROM group_files WHERE %s AND (document_id = '' OR document_id IS NULL)" % where, params)
            keep.extend([r["msg_id"] for r in rows2 if r["msg_id"]])
            return {"dedup_ids": keep, "total": len(keep)}
        except Exception as e:
            return {"error": "去重查询失败: %s" % e}

    # 2. 排序（dup 需要全表 GROUP BY 一次算重复数）
    dup_select, dup_join = "", ""
    if sort == "size":
        order_by = "file_size %s, msg_id DESC" % order
    elif sort == "dup":
        dup_select = ", COALESCE(d.c, 0) AS dc"
        dup_join = " LEFT JOIN (SELECT document_id AS did, COUNT(*) AS c FROM group_files WHERE document_id != '' GROUP BY document_id) d ON group_files.document_id = d.did"
        order_by = "dc DESC, msg_id DESC"
    else:
        order_by = "msg_id DESC"

    # 3. 总数（一次 COUNT，不加载数据）
    total = 0
    try:
        r = query_cache_db("SELECT COUNT(*) AS c FROM group_files WHERE %s" % where, params)
        total = r[0]["c"] if r else 0
    except Exception:
        pass

    # 4. 当前页文件（LIMIT/OFFSET，只加载 page_size 条；统一列需 media_type/hashtag/grouped_id）
    try:
        use_gid = _has_grouped_id_col()
        extra_cols = ", media_type, hashtag" if use_mt else ""
        if use_gid:
            extra_cols += ", grouped_id"
        rows = query_cache_db("""
            SELECT file_name, document_id, file_size, msg_id, scanned_at, chat_name, chat_id, invalid%s%s
            FROM group_files%s
            WHERE %s
            ORDER BY %s
            LIMIT ? OFFSET ?
        """ % (extra_cols, dup_select, dup_join, where, order_by), params + [page_size, offset])
    except Exception:
        rows = []

    # 5. 只查当前页文件的重复计数（不再全表 GROUP BY，10万条也快）
    id_counts = defaultdict(int)
    occ_map = {}
    doc_ids = [r["document_id"] for r in rows if r["document_id"]]
    if doc_ids:
        try:
            placeholders = ",".join("?" * len(doc_ids))
            for r in query_cache_db(
                "SELECT document_id, COUNT(*) AS c FROM group_files WHERE document_id IN (%s) AND document_id != '' GROUP BY document_id" % placeholders,
                doc_ids,
            ):
                id_counts[r["document_id"]] = r["c"]
        except Exception:
            pass
        # 出现序号：窗口函数按 msg_id 升序编号，最早一条 = 第一次出现
        try:
            for r in query_cache_db(
                "SELECT document_id, msg_id, ROW_NUMBER() OVER (PARTITION BY document_id ORDER BY msg_id) AS ord "
                "FROM group_files WHERE document_id IN (%s) AND document_id != ''" % placeholders,
                doc_ids,
            ):
                occ_map["%s|%s" % (r["document_id"], r["msg_id"])] = r["ord"]
        except Exception:
            pass

    files = [{
        "name": r["file_name"] or "",
        "doc_id": r["document_id"] or "",
        "size": r["file_size"] or 0,
        "msg_id": r["msg_id"],
        "count": id_counts.get(r["document_id"] or "", 0),
        "ord": occ_map.get("%s|%s" % (r["document_id"] or "", r["msg_id"]), 1),
        "chat_id": r["chat_id"],
        "chat_name": r["chat_name"] or "",
        "invalid": r["invalid"] or 0,
        "media_type": r["media_type"] if "media_type" in r.keys() else "",
        "hashtag": r["hashtag"] if "hashtag" in r.keys() else "",
        "grouped_id": str(r["grouped_id"]) if r["grouped_id"] is not None else "",
    } for r in rows]

    # 6. 全量分类统计（一次 SQL CASE WHEN，不加载数据到 Python；v1.2 用 media_type 口径）
    stats = {"photo": 0, "video": 0, "audio": 0, "other": 0, "invalid": 0}
    try:
        if use_mt:
            _stats_sql = """
                SELECT
                  SUM(CASE WHEN media_type='photo' THEN 1 ELSE 0 END) AS photo,
                  SUM(CASE WHEN media_type='video' THEN 1 ELSE 0 END) AS video,
                  SUM(CASE WHEN media_type='audio' THEN 1 ELSE 0 END) AS audio,
                  COUNT(*) AS total,
                  SUM(CASE WHEN invalid=1 THEN 1 ELSE 0 END) AS invalid
                FROM group_files WHERE chat_id=? AND invalid=0
            """
        else:
            _stats_sql = """
                SELECT
                  SUM(CASE WHEN %s THEN 1 ELSE 0 END) AS photo,
                  SUM(CASE WHEN %s THEN 1 ELSE 0 END) AS video,
                  SUM(CASE WHEN %s THEN 1 ELSE 0 END) AS audio,
                  COUNT(*) AS total,
                  SUM(CASE WHEN invalid=1 THEN 1 ELSE 0 END) AS invalid
                FROM group_files WHERE chat_id=? AND invalid=0
            """ % (_ext_cond(_IMG_EXT), _ext_cond(_VID_EXT), _ext_cond(_AUD_EXT))
        r = query_cache_db(_stats_sql, (chat_id,))
        if r:
            stats["photo"] = r[0]["photo"] or 0
            stats["video"] = r[0]["video"] or 0
            stats["audio"] = r[0]["audio"] or 0
            stats["other"] = (r[0]["total"] or 0) - stats["photo"] - stats["video"] - stats["audio"]
    except Exception:
        pass
    # 失效（源频道不可用）单独计数（在 invalid=0 统计之外再查一次）
    try:
        r = query_cache_db("SELECT COUNT(*) AS c FROM group_files WHERE chat_id=? AND invalid=1", (chat_id,))
        if r:
            stats["invalid"] = r[0]["c"] or 0
    except Exception:
        pass

    # 7. 最近请求状态
    req_status = "none"
    req_result = ""
    req_id = 0
    try:
        r = query_db("SELECT id, status, result FROM web_requests WHERE chat_id=? ORDER BY id DESC LIMIT 1", (chat_id,))
        if r:
            req_id = r[0]["id"]
            req_status = {0: "pending", 1: "running", 2: "done", 3: "failed"}.get(r[0]["status"], "none")
            req_result = r[0]["result"] or ""
    except Exception:
        pass
    return {
        "files": files, "total": total, "page": page, "page_size": page_size,
        "stats": stats, "req_status": req_status, "req_result": req_result, "req_id": req_id,
    }





def get_group_files(chat_id, page=1, page_size=100, q="", kind="all", sort="", order="desc", search_field="", grouped_id="", all_ids=0, dedup=0):
    """某群文件清单（分页+搜索+分类+排序+重复计数）；grouped_id 传媒体组ID时返回整组（跨页聚合勾选）；
    all_ids=1 返回全部 msg_id；dedup=1 返回去重后 msg_id。"""
    return _load_group_files(chat_id, page=page, page_size=page_size, q=q, kind=kind, sort=sort, order=order, search_field=search_field, grouped_id=grouped_id, all_ids=all_ids, dedup=dedup)


def _trigger():
    """请求写入后立即触发执行（非轮询：有任务就执行）"""
    from features.gfiles import context as _ctx
    _ctx.trigger()


def scan(chat_id, chat_name, mode="full", force=False):
    """写入群扫描请求"""
    from features.gfiles.group_browse import add_scan_request
    force_bool = str(force).lower() in ("1", "true", "yes")
    req_id, status = add_scan_request(int(chat_id), chat_name, mode=mode, force=force_bool)
    _trigger()
    return {"id": req_id, "status": status, "mode": mode, "force": force_bool}


def stop_scan(chat_id):
    """停止指定群正在进行的扫描"""
    from features.gfiles.group_browse import stop_scan as _stop
    return {"stopped": _stop(int(chat_id))}


def get_count(chat_id, chat_name):
    """写入群媒体分类统计请求"""
    from features.gfiles.group_browse import add_count_request
    req_id, status = add_count_request(int(chat_id), chat_name)
    _trigger()
    return {"id": req_id, "status": status}


def sync_dialogs():
    """写入对话列表同步请求"""
    from features.gfiles.group_browse import add_sync_request
    req_id, status = add_sync_request()
    _trigger()
    return {"id": req_id, "status": status}


def download(chat_id, chat_name, msg_id, file_name, document_id, file_size):
    """写入文件下载请求"""
    from features.gfiles.group_browse import add_download_request
    req_id, status = add_download_request(int(chat_id), chat_name, int(msg_id or 0), file_name, document_id, int(file_size or 0))
    _trigger()
    return {"id": req_id, "status": status}


def download_batch(body):
    """批量下载请求：勾选多个文件 → 一次请求 → 1 个任务（jid）登记全部文件。
    body: {chat_id, chat_name, msg_ids: [msg_id, ...]}
    msg_id 从群文件缓存表（group_files）反查文件信息，支持跨页勾选提交。"""
    from features.gfiles.group_browse import add_batch_download_request
    chat_id = body.get("chat_id")
    msg_ids = body.get("msg_ids") or []
    if not chat_id:
        return {"error": "缺少 chat_id"}
    if not isinstance(msg_ids, list) or not msg_ids:
        return {"error": "缺少文件列表"}
    ids = []
    for m in msg_ids:
        try:
            i = int(m)
            if i:
                ids.append(i)
        except (TypeError, ValueError):
            continue
    if not ids:
        return {"error": "文件列表为空"}
    # 从缓存表查勾选文件的完整信息（跨页文件也在表里）
    rows = []
    placeholders = ",".join("?" * len(ids))
    try:
        rows = query_cache_db(
            "SELECT msg_id, file_name, document_id, file_size FROM group_files "
            "WHERE chat_id=? AND msg_id IN (%s) AND invalid=0" % placeholders,
            [chat_id] + ids,
        )
    except Exception:
        rows = []
    if not rows:
        return {"error": "勾选的文件没有扫描缓存，请先扫描该群"}
    items = [{
        "msg_id": r["msg_id"],
        "file_name": r["file_name"] or "",
        "document_id": r["document_id"] or "",
        "file_size": r["file_size"] or 0,
    } for r in rows]
    req_id, status = add_batch_download_request(
        int(chat_id), str(body.get("chat_name") or ""), items, watch=body.get("watch") or 0)
    _trigger()
    return {"id": req_id, "status": status, "count": len(items)}


def watch_toggle(body):
    """群列表「🔁 监听」开关：开启=只自动下载该群以后的新文件（不扫描历史）；关闭=停止监听"""
    from features.gfiles.group_browse import toggle_watch_request
    import sqlite3, json as _json, datetime
    chat_id = body.get("chat_id")
    if not chat_id:
        return {"error": "缺少 chat_id"}
    chat_id_int = int(chat_id)
    from core.web_bridge import _look_db_conn
    conn = _look_db_conn()
    # 保存转发/下载选项，chat_id用int匹配
    if "forward_saved" in body:
        conn.execute("UPDATE dialogs SET forward_saved=? WHERE chat_id=?", (int(body.get("forward_saved")), chat_id_int))
    if "download_local" in body:
        conn.execute("UPDATE dialogs SET download_local=? WHERE chat_id=?", (int(body.get("download_local")), chat_id_int))
    conn.commit()
    conn.close()
    on = bool(body.get("on"))
    if "on" in body:
        req_id, status = toggle_watch_request(chat_id_int, on)
        _trigger()
        return {"id": req_id, "status": status, "on": on}
    return {"ok": True}


def get_request(req_id):
    """查询请求状态"""
    from features.gfiles.group_browse import get_request as _get
    r = _get(int(req_id))
    if not r:
        return {"error": "请求不存在"}
    return {"id": r["id"], "type": r["type"], "status": r["status"], "result": r["result"] or "", "chat_id": r["chat_id"]}


import sqlite3, json as _json, datetime
def scan_all_stats(body):
    from core.web_bridge import _look_db_conn
    conn = _look_db_conn()
    rows = conn.execute("SELECT chat_id FROM dialogs").fetchall()
    queued = 0
    for (cid,) in rows:
        try:
            cid_int = int(cid)
            conn.execute("INSERT INTO web_requests(type, chat_id, payload, status, created_at) VALUES('scan_group_stats', ?, ?, 0, ?)",
                         (str(cid), _json.dumps({"chat_id": cid_int}), datetime.datetime.now().isoformat()))
            queued += 1
        except Exception:
            pass
    conn.commit()
    conn.close()
    _trigger()
    return {"ok": True, "queued": queued}

def scan_one_stat(body):
    if not body or not body.get("chat_id"):
        return {"error": "缺少 chat_id"}
    try:
        chat_id = int(body.get("chat_id"))
    except (TypeError, ValueError):
        return {"error": "chat_id 必须为数字"}
    from core.web_bridge import _look_db_conn
    conn = _look_db_conn()
    conn.execute("INSERT INTO web_requests(type, chat_id, payload, status, created_at) VALUES('scan_group_stats', ?, ?, 0, ?)",
                 (str(chat_id), _json.dumps({"chat_id": chat_id}), datetime.datetime.now().isoformat()))
    conn.commit()
    conn.close()
    _trigger()
    return {"ok": True, "chat_id": chat_id}


# ===================== 扫描速度配置（存 data/scan_speed.json，可写且持久，保存后立即生效） =====================
_SCAN_SPEED_KEYS = [
    ("rate_every",   "DL_SCAN_RATE_EVERY",   20),
    ("rate_sleep",   "DL_SCAN_RATE_SLEEP",   0.3),
    ("heavy_on",     "DL_SCAN_HEAVY_ON",     True),
    ("heavy_every",  "DL_SCAN_HEAVY_EVERY",  100),
    ("heavy_sleep",  "DL_SCAN_HEAVY_SLEEP",  2.0),
    ("log_every",    "DL_SCAN_LOG_EVERY",    500),
]


def _scan_speed_file():
    # data 目录是正常可写挂载；.env 是单文件挂载在容器内只读，故配置独立存放
    return os.path.join(_DL_DIR, "scan_speed.json")


def _load_scan_speed_json():
    p = _scan_speed_file()
    if os.path.exists(p):
        try:
            import json
            with open(p, "r", encoding="utf-8") as f:
                d = json.load(f)
                return d if isinstance(d, dict) else {}
        except Exception:
            return {}
    return {}


def _cast(v, default):
    try:
        if isinstance(default, bool):
            if isinstance(v, str):
                return v not in ("0", "false", "False", "")
            return bool(v)
        if isinstance(default, float):
            return float(v)
        return int(v)
    except Exception:
        return default


def get_scan_speed():
    """读取当前扫描限速配置：优先 data/scan_speed.json，兜底 .env(os.environ)"""
    cfg = _load_scan_speed_json()
    out = {}
    for key, env, default in _SCAN_SPEED_KEYS:
        if key in cfg and cfg[key] is not None:
            out[key] = cfg[key]
        else:
            raw = os.getenv(env)
            out[key] = _cast(raw, default) if raw is not None else default
    return out


def save_scan_speed(body):
    """把扫描限速配置写入 data/scan_speed.json 并同步 os.environ（立即生效，无需重启）。

    body 字段：rate_every / rate_sleep / heavy_on / heavy_every / heavy_sleep（缺省则保持现值）"""
    import json
    cfg = _load_scan_speed_json()
    for key, env, default in _SCAN_SPEED_KEYS:
        if key in body and body[key] is not None:
            cfg[key] = body[key]
    try:
        with open(_scan_speed_file(), "w", encoding="utf-8") as f:
            json.dump(cfg, f, ensure_ascii=False, indent=2)
    except Exception as e:
        return {"error": f"写入扫描速度配置失败: {e}"}
    # 同步运行态：env 更新一份做兜底，media_scanner 每页也读 json
    for key, env, default in _SCAN_SPEED_KEYS:
        if key in body and body[key] is not None:
            v = body[key]
            os.environ[env] = ("1" if v else "0") if key == "heavy_on" else str(v)
    return {"ok": True, "config": get_scan_speed()}
