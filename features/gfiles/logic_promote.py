# -*- coding: utf-8 -*-
"""逻辑3：推广转发 — 配置/任务/预览/发送写操作（/api/promote/*）"""
from features.gfiles.shared_db import query_cache_db, _has_media_type_col, _ext_cond, _IMG_EXT, _VID_EXT, _AUD_EXT


def _trigger():
    """promote 任务写入后立即触发执行（非轮询：有任务就执行）"""
    try:
        from features.gfiles import context as _ctx
        _ctx.trigger()
    except Exception:
        pass

def _promote_db():
    """promote.db 访问（插件缺失时返回 None）"""
    try:
        from features.gfiles import promote_db
        return promote_db
    except Exception:
        return None


def _promote_preview(chat_id, page=1, page_size=50, kind="all", q="", search_field="", all_ids=False, dedup=False, grouped_id=""):
    """来源群文件清单预览（与群文件查询同库同口径：media_cache.group_files，invalid=0）
    q=搜索关键词；search_field=逗号分隔字段（name/tag/doc/msg/chat，空或 all=全部字段）
    grouped_id=媒体组ID：传入时返回该群该组全部有效 msg_id（跨页聚合勾选用）"""
    use_mt = _has_media_type_col()
    # 聚合勾选：整组查询优先（不受分页/搜索/筛选影响，只按群+组）
    gid = (grouped_id or "").strip()
    # gid=0是单文件的默认值，不算真正的相册，不做整组聚合查询
    if gid and gid != "0":
        ids = []
        try:
            rows = query_cache_db(
                "SELECT msg_id FROM group_files WHERE chat_id=? AND CAST(grouped_id AS TEXT)=? AND invalid=0 ORDER BY msg_id ASC",
                (chat_id, gid),
            )
            ids = [r["msg_id"] for r in rows]
        except Exception:
            ids = []
        return {"ok": True, "all_ids": ids, "count": len(ids)}
    conds = ["chat_id=?"]
    params = [chat_id]
    if q:
        like = "%%%s%%" % q
        # 搜索覆盖字段：文件名 / 标签 / 文件ID(document_id) / 消息ID(msg_id) / 对话ID(chat_id)
        fmap = {
            "name": "file_name",
            "tag": "hashtag",
            "doc": "document_id",
            "msg": "CAST(msg_id AS TEXT)",
            "chat": "CAST(chat_id AS TEXT)",
        }
        fields = [f.strip() for f in str(search_field).split(",") if f.strip()]
        if not fields or "all" in fields:
            active = ["name", "tag", "doc", "msg", "chat"]
        else:
            active = [f for f in fields if f in fmap]
        if not active:
            active = ["name", "tag", "doc", "msg", "chat"]
        ors = " OR ".join("%s LIKE ?" % fmap[f] for f in active)
        conds.append("(%s)" % ors)
        params.extend([like] * len(active))
    # kind 支持逗号多选：all / photo / video / audio / document / other / tag
    kinds = [k for k in str(kind).split(',') if k in ('all', 'photo', 'video', 'audio', 'document', 'other', 'tag', 'invalid')]
    if kinds and 'all' not in kinds and 'invalid' in kinds:
        # 失效优先：只看失效文件，忽略其它类型条件
        conds.append('invalid=1')
        kinds = [k for k in kinds if k != 'invalid']
        if not kinds:
            kinds = ['__invalid_only__']
    if kinds and 'all' not in kinds:
        ors = []
        mt = []
        if use_mt:
            if 'tag' in kinds:
                ors.append("(hashtag IS NOT NULL AND hashtag != '')")
            mt = [k for k in kinds if k in ('photo', 'video', 'audio', 'document')]
            if mt:
                ors.append("media_type IN (%s)" % ",".join("?" * len(mt)))
            if 'other' in kinds:
                ors.append("media_type IN ('document','')")
        else:
            cmap = {'photo': "(%s)" % _ext_cond(_IMG_EXT), 'video': "(%s)" % _ext_cond(_VID_EXT),
                    'audio': "(%s)" % _ext_cond(_AUD_EXT)}
            for k in kinds:
                if k in cmap:
                    ors.append(cmap[k])
            if 'other' in kinds:
                ors.append("(NOT (%s) AND NOT (%s) AND NOT (%s))" % (_ext_cond(_IMG_EXT), _ext_cond(_VID_EXT), _ext_cond(_AUD_EXT)))
        if ors:
            conds.append("(" + " OR ".join(ors) + ")")
            params += mt
    where = " AND ".join(conds)
    # 全选全部：返回当前筛选条件下所有有效 msg_id（不含失效）
    if all_ids:
        ids = []
        try:
            rows = query_cache_db(
                "SELECT msg_id FROM group_files WHERE %s AND invalid=0 ORDER BY msg_id DESC" % where, params)
            ids = [r["msg_id"] for r in rows]
        except Exception:
            try:
                rows = query_cache_db(
                    "SELECT msg_id FROM group_files WHERE %s ORDER BY msg_id DESC" % where, params)
                ids = [r["msg_id"] for r in rows]
            except Exception:
                ids = []
        return {"ok": True, "all_ids": ids, "count": len(ids)}
    # 去除重复：按 document_id 去重（每个文件保留最新一条 msg_id；document_id 为空的正常保留）
    if dedup:
        ids = []
        try:
            rows = query_cache_db(
                "SELECT msg_id FROM group_files WHERE %s AND invalid=0 AND document_id='' "
                "UNION "
                "SELECT MAX(msg_id) FROM group_files WHERE %s AND invalid=0 AND document_id!='' GROUP BY document_id "
                "ORDER BY msg_id DESC" % (where, where), params + params)
            ids = [r["msg_id"] for r in rows]
        except Exception:
            ids = []
        return {"ok": True, "dedup_ids": ids, "count": len(ids)}
    offset = (page - 1) * page_size
    total = 0
    try:
        r = query_cache_db("SELECT COUNT(*) AS c FROM group_files WHERE %s" % where, params)
        total = r[0]["c"] if r else 0
    except Exception:
        pass
    rows = []
    try:
        rows = query_cache_db(
            "SELECT file_name, document_id, file_size, msg_id, media_type, hashtag, invalid, grouped_id, chat_id FROM group_files "
            "WHERE %s ORDER BY msg_id DESC LIMIT ? OFFSET ?" % where,
            params + [page_size, offset],
        )
    except Exception:
        # 旧库无 media_type/hashtag 列 → 降级查询
        try:
            rows = query_cache_db(
                "SELECT file_name, document_id, file_size, msg_id, invalid, chat_id FROM group_files "
                "WHERE %s ORDER BY msg_id DESC LIMIT ? OFFSET ?" % where,
                params + [page_size, offset],
            )
        except Exception:
            rows = []
    files = [{
        "name": r["file_name"] or "",
        "doc_id": r["document_id"] or "",
        "size": r["file_size"] or 0,
        "msg_id": r["msg_id"],
        "media_type": r["media_type"] if "media_type" in r.keys() else "",
        "hashtag": r["hashtag"] if "hashtag" in r.keys() else "",
        "invalid": 1 if ("invalid" in r.keys() and r["invalid"]) else 0,
        "grouped_id": str(r["grouped_id"]) if r["grouped_id"] is not None else 0,
        "chat_id": r["chat_id"] if "chat_id" in r.keys() else chat_id,
    } for r in rows]
    # 类型计数（全部/图片/视频/音乐/文档/其它/#标签），供筛选胶囊显示真实数字
    stats = {"all": 0, "photo": 0, "video": 0, "audio": 0, "document": 0, "other": 0, "tag": 0}
    try:
        r = query_cache_db("SELECT COUNT(*) AS c FROM group_files WHERE chat_id=?", (chat_id,))
        stats["all"] = r[0]["c"] if r else 0
        rows = query_cache_db(
            "SELECT media_type, COUNT(*) AS c FROM group_files WHERE chat_id=? GROUP BY media_type",
            (chat_id,))
        for r in rows:
            mt = r["media_type"] or ""
            if mt in stats:
                stats[mt] = r["c"]
            else:
                stats["other"] += r["c"]
        r = query_cache_db(
            "SELECT COUNT(*) AS c FROM group_files WHERE chat_id=? AND hashtag IS NOT NULL AND hashtag != ''",
            (chat_id,))
        stats["tag"] = r[0]["c"] if r else 0
        r = query_cache_db(
            "SELECT COUNT(*) AS c FROM group_files WHERE chat_id=? AND invalid=1",
            (chat_id,))
        stats["invalid"] = r[0]["c"] if r else 0
    except Exception:
        pass
    return {"files": files, "total": total, "page": page, "page_size": page_size, "stats": stats}




# ==== 读操作 ====
def get_configs():
    pdb = _promote_db()
    if not pdb:
        return {"error": "推广转发插件未安装"}
    # 手动推广转发页只显示手动配置（auto_listen=0）；监听规则（auto_listen=1）只在监听推广转发页展示，避免混显/误删
    return {"ok": True, "configs": [c for c in pdb.list_configs() if not c.get("auto_listen")]}


def get_tasks(limit=30):
    pdb = _promote_db()
    if not pdb:
        return {"error": "推广转发插件未安装"}
    tasks = pdb.list_tasks(limit)
    for t in tasks:
        t["send_count"] = pdb.count_sends_by_task(t["id"])
        # 跳过/失败明细（详情弹窗展示用）：带上文件名/大小/源会话/目标群已有那条的 msg_id，页面才能拼链接
        sf = pdb.get_skip_fail_by_task(t["id"])
        t["skip_fail"] = [{
            "src_msg_id": d.get("src_msg_id"),
            "kind": d.get("kind"),
            "reason": d.get("reason"),
            "created_at": d.get("created_at"),
            "src_chat_id": d.get("src_chat_id"),
            "src_name": d.get("src_name") or "",
            "src_size": d.get("src_size") or 0,
            "dst_msg_id": d.get("dst_msg_id") or 0,
        } for d in sf]
    return {"ok": True, "tasks": tasks}


def preview(chat_id, page=1, page_size=50, kind="all", q="", search_field="", all_ids=False, dedup=False, grouped_id=""):
    if not chat_id:
        return {"error": "缺少 chat_id"}
    return _promote_preview(int(chat_id), page, page_size, kind, q, search_field, all_ids, dedup, grouped_id)


# ==== 写操作（POST）====
def post_save(body):
    pdb = _promote_db()
    if not pdb:
        return {"error": "推广转发插件未安装"}
    cfg_id = pdb.save_config(body)
    # 保存后立即同步 auto_listen 监听（开启/关闭即生效，不依赖任务触发；差集才动开销极小）
    try:
        from features.gfiles import context, promote_manager
        mgr = context.get_manager()
        if mgr and mgr.mtproto_client and mgr.mtproto_client.client:
            promote_manager._sync_auto_listen(mgr)
    except Exception:
        pass
    return {"ok": True, "id": cfg_id}


def post_delete(body):
    pdb = _promote_db()
    if not pdb:
        return {"error": "推广转发插件未安装"}
    pdb.delete_config(int(body.get("id") or 0))
    return {"ok": True}


def post_start(body):
    pdb = _promote_db()
    if not pdb:
        return {"error": "推广转发插件未安装"}
    cfg = pdb.get_config(int(body.get("cfg_id") or 0))
    if not cfg:
        return {"error": "配置不存在"}
    filters = body.get("filters") or cfg.get("filters") or "all"
    album = 1 if str(body.get("album", 1)) in ("1", "true", "True", "on") else 0
    send_by = "bot" if str(body.get("send_by") or cfg.get("send_by") or "user") in ("bot", "Bot", "BOT") else "user"
    # 透传配置的附加项到任务（标签/自定义文案/附文件名/无权限下载上传/节流），否则"按配置开始转发"不应用附加配置
    tid = pdb.create_task(cfg["id"], cfg["src_chat_id"], cfg["dst_chat_id"], filters=filters, album=album,
                          caption_mode=cfg.get("caption_mode") or 0, custom_text=cfg.get("custom_text") or "",
                          tag=cfg.get("tag") or 0, relay=cfg.get("relay_download") or 0, filename=cfg.get("filename") or 0,
                          batch_size=cfg.get("batch_size") or 100, wait_sec=cfg.get("wait_sec") or 5, rand_sec=cfg.get("rand_sec") or 3,
                          send_by=send_by,
                          batch_min=int(body.get("batch_min") or 0), batch_max=int(body.get("batch_max") or 0),
                          rest_min=int(body.get("rest_min") or 0), rest_max=int(body.get("rest_max") or 0))
    _trigger()
    return {"ok": True, "task_id": tid}
    # [FIX-20261024-D-10] 已删除不可达的第二行 return {"ok": True, "task_id": tid}


def post_stop(body):
    pdb = _promote_db()
    if not pdb:
        return {"error": "推广转发插件未安装"}
    pdb.stop_task(int(body.get("task_id") or 0))
    return {"ok": True}


def post_recall(body):
    pdb = _promote_db()
    if not pdb:
        return {"error": "推广转发插件未安装"}
    src_task = int(body.get("task_id") or 0)
    if not src_task:
        return {"error": "缺少 task_id"}
    cnt = pdb.count_sends_by_task(src_task)
    if cnt <= 0:
        return {"error": "该任务没有可撤回的发送记录"}
    t = pdb.get_task(src_task)
    tid = pdb.create_task(0, t["src_chat_id"] if t else 0, t["dst_chat_id"] if t else 0,
                          filters="all", task_type="recall", src_task_id=src_task)
    _trigger()
    return {"ok": True, "task_id": tid, "count": cnt}


def post_retry(body):
    pdb = _promote_db()
    if not pdb:
        return {"error": "推广转发插件未安装"}
    new_id = pdb.retry_task(int(body.get("task_id") or 0))
    if not new_id:
        return {"error": "任务不存在"}
    _trigger()
    return {"ok": True, "task_id": new_id}


def post_retry_fail(body):
    """单条失败重试：对某任务失败明细里的一条，创建只含该消息的转发任务，走完整拉取+发送链路。
    成功后从失败明细移除该条。"""
    pdb = _promote_db()
    if not pdb:
        return {"error": "推广转发插件未安装"}
    tid = int(body.get("task_id") or 0)
    mid = int(body.get("src_msg_id") or 0)
    if not tid or not mid:
        return {"error": "缺少 task_id / src_msg_id"}
    t = pdb.get_task(tid)
    if not t:
        return {"error": "任务不存在"}
    # 校验该条确实在失败明细里
    detail = [d for d in pdb.get_skip_fail_by_task(tid) if d.get("kind") == "fail" and d.get("src_msg_id") == mid]
    if not detail:
        return {"error": "该消息不在失败明细中（可能已重试成功）"}
    # 复用原任务的转发参数，创建只含这一条的单发任务（保留相册/发送执行者等）
    ntid = pdb.create_task(
        t.get("cfg_id") or 0, t["src_chat_id"], t["dst_chat_id"],
        filters="all", msg_ids=str(mid),
        caption_mode=t.get("caption_mode") or 0, custom_text=t.get("custom_text") or "",
        tag=t.get("tag") or 0, album=1 if t.get("album") in (None, 1) else t.get("album"),
        relay=t.get("relay") or 0, filename=t.get("filename") or 0,
        batch_size=t.get("batch_size") or 100, wait_sec=t.get("wait_sec") or 5, rand_sec=t.get("rand_sec") or 3,
        send_by=t.get("send_by") or "user",
        batch_min=t.get("batch_min") or 0, batch_max=t.get("batch_max") or 0,
        rest_min=t.get("rest_min") or 0, rest_max=t.get("rest_max") or 0)
    _trigger()
    return {"ok": True, "task_id": ntid, "src_msg_id": mid}


def post_delete_task(body):
    pdb = _promote_db()
    if not pdb:
        return {"error": "推广转发插件未安装"}
    pdb.delete_task(int(body.get("task_id") or 0))
    return {"ok": True}


def post_send(body):
    pdb = _promote_db()
    if not pdb:
        return {"error": "推广转发插件未安装"}
    src = int(body.get("src_chat_id") or 0)
    dst = int(body.get("dst_chat_id") or 0)
    msg_ids = body.get("msg_ids") or []
    if isinstance(msg_ids, list):
        msg_ids = ",".join(str(x) for x in msg_ids if str(x).isdigit())
    if not src or not dst or not str(msg_ids).strip():
        return {"error": "缺少 src_chat_id / dst_chat_id / msg_ids"}
    caption_mode = int(body.get("caption_mode") or 0)
    custom_text = body.get("custom_text") or ""
    tag = 1 if str(body.get("tag") or 0) in ("1", "true", "True", "on") else 0
    album = 1 if str(body.get("album", 1)) in ("1", "true", "True", "on") else 0
    relay = 1 if str(body.get("relay") or 0) in ("1", "true", "True", "on") else 0
    filename = 1 if str(body.get("filename") or 0) in ("1", "true", "True", "on") else 0
    batch_size = int(body.get("batch_size") or 100)
    wait_sec = int(body.get("wait_sec") or 5)
    rand_sec = int(body.get("rand_sec") or 3)
    send_by = "bot" if str(body.get("send_by") or "user") in ("bot", "Bot", "BOT") else "user"
    batch_min = int(body.get("batch_min") or 0)
    batch_max = int(body.get("batch_max") or 0)
    rest_min = int(body.get("rest_min") or 0)
    rest_max = int(body.get("rest_max") or 0)
    cfg_id = int(body.get("cfg_id") or 0)
    tid = pdb.create_task(cfg_id, src, dst, filters="all", msg_ids=str(msg_ids),
                          caption_mode=caption_mode, custom_text=custom_text, tag=tag, album=album, relay=relay, filename=filename, batch_size=batch_size, wait_sec=wait_sec, rand_sec=rand_sec, send_by=send_by,
                          batch_min=batch_min, batch_max=batch_max, rest_min=rest_min, rest_max=rest_max)
    _trigger()
    return {"ok": True, "task_id": tid}


def post_cond_start(body):
    """条件选择模式：多来源×多目标按执行模式(A直接开始/B先建索引/C全量扫描)+动作(forward/download)创建任务。
    ①~⑥ 配置参数存任务行（cfg_id=0 直转）。返回 task_id。"""
    pdb = _promote_db()
    if not pdb:
        return {"error": "推广转发插件未安装"}
    src_ids = [int(x) for x in (body.get("src_ids") or []) if str(x).strip().lstrip('-').isdigit()]
    dst_ids = [int(x) for x in (body.get("dst_ids") or []) if str(x).strip().lstrip('-').isdigit()]
    if not src_ids or not dst_ids:
        return {"error": "缺少来源群 / 目标群"}
    msg_ids = body.get("msg_ids") or []
    if isinstance(msg_ids, list):
        msg_ids = ",".join(str(x) for x in msg_ids if str(x).isdigit())
    elif isinstance(msg_ids, str):
        msg_ids = ",".join(x.strip() for x in msg_ids.split(",") if x.strip().isdigit())
    filters = (body.get("filters") or "all").strip()
    exec_mode = (body.get("exec_mode") or "A").upper()
    if exec_mode not in ("A", "B", "C"):
        exec_mode = "A"
    action = (body.get("action") or "forward").lower()
    if action not in ("forward", "download"):
        action = "forward"
    album = 1 if str(body.get("album", 1)) in ("1", "true", "True", "on") else 0
    relay = 1 if str(body.get("relay") or 0) in ("1", "true", "True", "on") else 0
    filename = 1 if str(body.get("filename") or 0) in ("1", "true", "True", "on") else 0
    tag = 1 if str(body.get("tag") or 0) in ("1", "true", "True", "on") else 0
    send_by = "bot" if str(body.get("send_by") or "user") in ("bot", "Bot", "BOT") else "user"
    promo_every = int(body.get("promo_every") or 0)
    promo_text = (body.get("promo_text") or "").strip()
    caption_mode = int(body.get("caption_mode") or 0)
    custom_text = (body.get("custom_text") or "")
    batch_size = int(body.get("batch_size") or 100)
    wait_sec = int(body.get("wait_sec") or 5)
    rand_sec = int(body.get("rand_sec") or 3)
    batch_min = int(body.get("batch_min") or 0)
    batch_max = int(body.get("batch_max") or 0)
    rest_min = int(body.get("rest_min") or 0)
    rest_max = int(body.get("rest_max") or 0)
    # 多来源×多目标：每个组合建一条独立 promote_task（复用现有转发/停止/续传/进度链路，最稳）
    tids = []
    for src in src_ids:
        for dst in dst_ids:
            tid = pdb.create_task(
                0, src, dst, filters=filters, msg_ids=str(msg_ids),
                caption_mode=caption_mode, custom_text=custom_text, tag=tag, album=album,
                relay=relay, filename=filename, batch_size=batch_size, wait_sec=wait_sec, rand_sec=rand_sec,
                send_by=send_by, exec_mode=exec_mode, action=action,
                promo_every=promo_every, promo_text=promo_text,
                batch_min=batch_min, batch_max=batch_max, rest_min=rest_min, rest_max=rest_max)
            tids.append(tid)
    _trigger()
    return {"ok": True, "tasks": tids, "count": len(tids)}
