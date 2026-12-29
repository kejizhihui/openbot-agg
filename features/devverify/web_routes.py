# -*- coding: utf-8 -*-
"""
【devverify web 路由】挂到 core 统一 web（7777），替代原独立子进程 web_server.py。

架构（与项目重构一致）：
  - 不单独开 web 子进程，路由直接注册到 core web_server 的 FastAPI app
  - 主进程内运行，直接拿到 manager（已登录 MTProto client / Bot API）
  - MTProto 操作：投递到主进程 loop 执行（Telethon client 绑定主进程启动 loop，
    不能在 FastAPI 请求 loop 直接 await），同步返回（无需跨进程写表轮询）
  - 数据库/文件读接口：直接读 data/（复用 core.database 路径常量）
"""
import asyncio
import time

from fastapi import FastAPI

from core.context import get_manager
from features.devverify import devverify_bridge as bridge
from features.devverify import logic_download, logic_promote, logic_scan
from features.devverify import logic_config, logic_logs, logic_db, verify


async def _mtproto(req_type, params):
    """执行需要 MTProto 的操作：投递到主进程 loop，等待结果后返回"""
    mgr = get_manager()
    if not mgr:
        return {"ok": False, "error": "主进程未就绪"}
    loop = getattr(mgr, "loop", None)
    if loop is None:
        return {"ok": False, "error": "主进程事件循环未就绪"}
    try:
        fut = asyncio.run_coroutine_threadsafe(
            bridge.process_request(mgr, req_type, params), loop
        )
        # [FIX-20261024-C-11] 加 60s 超时，后端挂起时 FastAPI 请求不永久挂起
        result = await asyncio.wait_for(asyncio.wrap_future(fut), timeout=60)
        return {"ok": True, "data": result}
    except asyncio.TimeoutError:
        return {"ok": False, "error": "后端处理超时（60s）"}
    except Exception as e:
        return {"ok": False, "error": str(e)}


async def _reset_poll_task(mgr, reason: str):
    """在主进程 loop 内强制重建 PTB 轮询（带 30s 节流，与 client_manager._monitor_step 共用冷却）。
    用于"重置要命令"：命令链路兜底，AI/外部可调用，不用重启容器。"""
    last = getattr(mgr, "_last_poll_rebuild", 0.0)
    now = time.monotonic()
    if now - last < 30:
        return {"ok": False, "skip": True, "data": "30s 内已重建过（冷却中，请稍后再试）"}
    mgr._last_poll_rebuild = now
    await mgr._force_rebuild_poll()
    return {"ok": True, "data": f"轮询已强制重建（原因: {reason}）"}


def register_routes(app: FastAPI):
    # ===== MTProto 读接口 =====
    @app.get("/api/devverify/chat/info")
    async def dv_chat_info(chat_id: int):
        return await _mtproto("chat_info", {"chat_id": chat_id})

    @app.get("/api/devverify/chat/permissions")
    async def dv_chat_permissions(chat_id: int):
        return await _mtproto("chat_permissions", {"chat_id": chat_id})

    @app.get("/api/devverify/chat/messages")
    async def dv_chat_messages(chat_id: int, limit: int = 20):
        return await _mtproto("chat_messages", {"chat_id": chat_id, "limit": limit})

    @app.get("/api/devverify/chat/members")
    async def dv_chat_members(chat_id: int, limit: int = 50):
        return await _mtproto("chat_members", {"chat_id": chat_id, "limit": limit})

    @app.get("/api/devverify/media_scan")
    async def dv_media_scan(chat_id: int, limit: int = 2000, files: int = 100, oldest: int = 1, ids: str = ""):
        return await _mtproto("media_scan", {"chat_id": chat_id, "limit": limit, "files": files,
                                             "oldest": bool(oldest), "ids": ids})

    @app.get("/api/devverify/bot/info")
    async def dv_bot_info():
        return await _mtproto("bot_info", {})

    @app.get("/api/devverify/bot/in_chats")
    async def dv_bot_in_chats():
        return await _mtproto("bot_in_chats", {})

    @app.get("/api/devverify/bot/can_send")
    async def dv_bot_can_send(chat_id: int):
        return await _mtproto("bot_can_send", {"chat_id": chat_id})

    @app.get("/api/devverify/bot/can_send_media")
    async def dv_bot_can_send_media(chat_id: int):
        return await _mtproto("bot_can_send_media", {"chat_id": chat_id})

    # ===== 数据库/文件读接口（直接读 data/，不走 MTProto） =====
    @app.get("/api/devverify/download/list")
    async def dv_download_list():
        return {"ok": True, "data": logic_download.list_download_tasks()}

    @app.get("/api/devverify/download/detail")
    async def dv_download_detail(task_id: int):
        return {"ok": True, "data": logic_download.get_download_detail(task_id)}

    @app.get("/api/devverify/download/files")
    async def dv_download_files(chat_id: int):
        return {"ok": True, "data": logic_download.get_download_files(chat_id)}

    @app.get("/api/devverify/download/verify")
    async def dv_download_verify(task_id: int):
        return {"ok": True, "data": verify.verify_download_task(task_id)}

    @app.get("/api/devverify/scan/status")
    async def dv_scan_status(chat_id: int):
        return {"ok": True, "data": logic_scan.get_scan_status(chat_id)}

    @app.get("/api/devverify/scan/files")
    async def dv_scan_files(chat_id: int, limit: int = 50):
        return {"ok": True, "data": logic_scan.get_scan_files(chat_id, limit)}

    @app.get("/api/devverify/scan/verify")
    async def dv_scan_verify(chat_id: int):
        return {"ok": True, "data": verify.verify_scan_result(chat_id)}

    @app.get("/api/devverify/promote/list")
    async def dv_promote_list():
        return {"ok": True, "data": logic_promote.list_promote_tasks()}

    @app.get("/api/devverify/promote/detail")
    async def dv_promote_detail(task_id: int):
        return {"ok": True, "data": logic_promote.get_promote_detail(task_id)}

    @app.get("/api/devverify/promote/sends")
    async def dv_promote_sends(task_id: int):
        return {"ok": True, "data": logic_promote.get_promote_sends(task_id)}

    @app.get("/api/devverify/promote/verify")
    async def dv_promote_verify(task_id: int):
        return {"ok": True, "data": verify.verify_promote_task(task_id)}

    @app.get("/api/devverify/config/promote")
    async def dv_config_promote():
        return {"ok": True, "data": logic_config.get_promote_config()}

    @app.get("/api/devverify/config/gfiles")
    async def dv_config_gfiles():
        return {"ok": True, "data": logic_config.get_gfiles_config()}

    @app.get("/api/devverify/logs")
    async def dv_logs(since: str = "10m", keyword: str = None):
        return {"ok": True, "data": logic_logs.get_logs(since, keyword)}

    @app.get("/api/devverify/logs/tail")
    async def dv_logs_tail(lines: int = 50):
        return {"ok": True, "data": logic_logs.get_tail_logs(lines)}

    @app.get("/api/devverify/db/tables")
    async def dv_db_tables():
        return {"ok": True, "data": logic_db.get_tables()}

    @app.get("/api/devverify/db")
    async def dv_db(table: str, limit: int = 10):
        return {"ok": True, "data": logic_db.get_table_data(table, limit)}

    # [FIX-20261202-R10] 执行 SQL 改成 POST：原来 GET + query 参数，
    #   一条 SELECT 就能被 CSRF（<img src=".../db/query?sql=...">）在管理员浏览器里带出去，
    #   结果还会落进第三方日志。改 POST 后至少不是"点个链接就执行"。
    @app.post("/api/devverify/db/query")
    async def dv_db_query(body: dict):
        return {"ok": True, "data": logic_db.query_db((body or {}).get("sql", ""))}

    # ===== MTProto 写操作（POST） =====
    @app.post("/api/devverify/create_chat")
    async def dv_create_chat(body: dict):
        return await _mtproto("create_chat", {"title": body.get("title"), "usernames": body.get("usernames", []), "kind": body.get("kind", "group")})


    @app.post("/api/devverify/upgrade_group")
    async def dv_upgrade_group(body: dict):
        return await _mtproto("upgrade_group", {"chat_id": body.get("chat_id")})
    @app.post("/api/devverify/send_message")
    async def dv_send_message(body: dict):
        return await _mtproto("send_message", {"chat_id": body.get("chat_id"), "text": body.get("text"),
                                                "as_bot": body.get("as_bot", False)})

    # [FIX-20261024-C-07] 安全守卫：file_path 限制在 download/、data/ 白名单目录内
    import os as _os
    _APP_ROOT = "/app"
    _ALLOWED_FILE_DIRS = [_os.path.join(_APP_ROOT, "download"), _os.path.join(_APP_ROOT, "data")]
    def _safe_file_path(p):
        if not p:
            return None
        full = _os.path.abspath(p)
        for d in _ALLOWED_FILE_DIRS:
            d_abs = _os.path.abspath(d)
            if full == d_abs or full.startswith(d_abs + _os.sep):
                return full
        return None

    @app.post("/api/devverify/send_file")
    async def dv_send_file(body: dict):
        fp = _safe_file_path(body.get("file_path"))
        if fp is None:
            return {"ok": False, "error": "file_path 必须在 /app/download/ 或 /app/data/ 内"}
        return await _mtproto("send_file", {"chat_id": body.get("chat_id"), "file_path": fp,
                                             "caption": body.get("caption"), "as_bot": body.get("as_bot", False)})

    @app.post("/api/devverify/forward_message")
    async def dv_forward_message(body: dict):
        return await _mtproto("forward_message", {"from_chat_id": body.get("from_chat_id"),
                                                  "message_ids": body.get("message_ids", body.get("message_id")),
                                                  "to_chat_id": body.get("to_chat_id")})

    @app.post("/api/devverify/add_user_to_chat")
    async def dv_add_user_to_chat(body: dict):
        return await _mtproto("add_user_to_chat", {"chat_id": body.get("chat_id"), "user_id": body.get("user_id")})

    @app.post("/api/devverify/delete_chat")
    async def dv_delete_chat(body: dict):
        return await _mtproto("delete_chat", {"chat_id": body.get("chat_id")})

    @app.post("/api/devverify/set_bot_admin")
    async def dv_set_bot_admin(body: dict):
        return await _mtproto("set_bot_admin", {"chat_id": body.get("chat_id")})

    @app.post("/api/devverify/set_chat_photo")
    async def dv_set_chat_photo(body: dict):
        pp = _safe_file_path(body.get("photo_path"))
        if pp is None:
            return {"ok": False, "error": "photo_path 必须在 /app/download/ 或 /app/data/ 内"}
        return await _mtproto("set_chat_photo", {"chat_id": body.get("chat_id"), "photo_path": pp})

    # ===== 跨插件调用（POST） =====
    @app.post("/api/devverify/create_download")
    async def dv_create_download(body: dict):
        return await _mtproto("create_download", {"url": body.get("url"), "aggregate": body.get("aggregate", True),
                                                   "skip_dup": body.get("skip_dup", False)})

    @app.post("/api/devverify/promote_start")
    async def dv_promote_start(body: dict):
        return await _mtproto("promote_start", {"cfg_id": body.get("cfg_id"), "filters": body.get("filters"),
                                                  "album": body.get("album", 1)})

    @app.post("/api/devverify/promote_stop")
    async def dv_promote_stop(body: dict):
        return await _mtproto("promote_stop", {"task_id": body.get("task_id")})

    @app.post("/api/devverify/sc_save")
    async def dv_sc_save(body: dict):
        return await _mtproto("sc_save", {"from_chat_id": body.get("from_chat_id"),
                                           "message_id": body.get("message_id"),
                                           "tags_text": body.get("tags_text", "")})

    @app.post("/api/devverify/gm_ban")
    async def dv_gm_ban(body: dict):
        return await _mtproto("gm_ban", {"chat_id": body.get("chat_id"), "user_id": body.get("user_id")})

    @app.post("/api/devverify/gm_unban")
    async def dv_gm_unban(body: dict):
        return await _mtproto("gm_unban", {"chat_id": body.get("chat_id"), "user_id": body.get("user_id")})

    @app.post("/api/devverify/gm_delete")
    async def dv_gm_delete(body: dict):
        return await _mtproto("gm_delete", {"chat_id": body.get("chat_id"),
                                              "msg_id": body.get("msg_id"),
                                              "msg_ids": body.get("msg_ids")})

    @app.post("/api/devverify/gm_mute")
    async def dv_gm_mute(body: dict):
        return await _mtproto("gm_mute", {"chat_id": body.get("chat_id"), "user_id": body.get("user_id"),
                                           "minutes": body.get("minutes", 60)})

    # [FIX-20261026-C] 重置"要命令"：强制重建 PTB 轮询（命令链路兜底接口，AI/外部可调用，不用重启容器）
    @app.post("/api/devverify/reset_poll")
    async def dv_reset_poll(body: dict = None):
        mgr = get_manager()
        if not mgr:
            return {"ok": False, "error": "主进程未就绪"}
        loop = getattr(mgr, "loop", None)
        if loop is None:
            return {"ok": False, "error": "主进程事件循环未就绪"}
        reason = (body or {}).get("reason") or "外部调用 reset_poll"
        try:
            fut = asyncio.run_coroutine_threadsafe(_reset_poll_task(mgr, reason), loop)
            result = await asyncio.wait_for(asyncio.wrap_future(fut), timeout=35)
            return {"ok": True, "data": result}
        except asyncio.TimeoutError:
            return {"ok": False, "error": "重建超时（35s）"}
        except Exception as e:
            return {"ok": False, "error": str(e)}

    # ===== 能力扫描 / 下载控制 / MTProto 状态 =====
    @app.get("/api/devverify/capabilities")
    async def dv_capabilities():
        from features.devverify import capability_scanner
        return {"ok": True, "data": capability_scanner.get_capabilities()}

    @app.post("/api/devverify/capabilities/scan")
    async def dv_capabilities_scan():
        from features.devverify import capability_scanner
        return {"ok": True, "data": capability_scanner.scan_capabilities()}

    @app.post("/api/devverify/download/stop")
    async def dv_download_stop(body: dict):
        return await _mtproto("download_stop", {"jid": body.get("jid")})

    @app.post("/api/devverify/download/continue")
    async def dv_download_continue(body: dict):
        return await _mtproto("download_continue", {"jid": body.get("jid")})

    @app.post("/api/devverify/download/delete")
    async def dv_download_delete(body: dict):
        return await _mtproto("download_delete", {"jid": body.get("jid")})

    @app.get("/api/devverify/mtproto/status")
    async def dv_mtproto_status():
        return await _mtproto("mtproto_status", {})

    # 首页：接口清单
    @app.get("/api/devverify")
    async def dv_index():
        return {"ok": True, "data": {
            "name": "豆包验证服务", "version": "2.0",
            "mode": "单进程 · 主进程内运行 · 挂 core web 7777 · on-demand 无轮询",
            "interact": "HTTP 调用本页 /api/devverify/* 或直接写 data/look.db 的 devverify_requests 表",
            "endpoints": [
                {"method": "GET", "path": "/api/devverify/chat/info", "desc": "群信息"},
                {"method": "GET", "path": "/api/devverify/chat/messages", "desc": "读群消息"},
                {"method": "GET", "path": "/api/devverify/chat/members", "desc": "群成员"},
                {"method": "GET", "path": "/api/devverify/chat/permissions", "desc": "群权限"},
                {"method": "GET", "path": "/api/devverify/bot/info", "desc": "bot信息"},
                {"method": "GET", "path": "/api/devverify/bot/in_chats", "desc": "bot所在群"},
                {"method": "GET", "path": "/api/devverify/bot/can_send", "desc": "能不能发消息"},
                {"method": "GET", "path": "/api/devverify/bot/can_send_media", "desc": "能不能发媒体"},
                {"method": "GET", "path": "/api/devverify/download/list", "desc": "下载任务列表"},
                {"method": "GET", "path": "/api/devverify/download/detail", "desc": "下载任务详情"},
                {"method": "GET", "path": "/api/devverify/download/files", "desc": "下载目录文件"},
                {"method": "GET", "path": "/api/devverify/download/verify", "desc": "验证下载结果"},
                # [FIX-20261024-C-17] 补齐 index 缺失的端点
                {"method": "POST", "path": "/api/devverify/download/stop", "desc": "停止下载任务"},
                {"method": "POST", "path": "/api/devverify/download/continue", "desc": "继续下载任务"},
                {"method": "POST", "path": "/api/devverify/download/delete", "desc": "删除下载任务"},
                {"method": "GET", "path": "/api/devverify/mtproto/status", "desc": "MTProto 连接状态"},
                {"method": "GET", "path": "/api/devverify/scan/status", "desc": "扫描进度"},
                {"method": "GET", "path": "/api/devverify/scan/files", "desc": "扫描结果"},
                {"method": "GET", "path": "/api/devverify/scan/verify", "desc": "验证扫描结果"},
                {"method": "GET", "path": "/api/devverify/promote/list", "desc": "转发任务列表"},
                {"method": "GET", "path": "/api/devverify/promote/detail", "desc": "转发任务详情"},
                {"method": "GET", "path": "/api/devverify/promote/sends", "desc": "发送记录"},
                {"method": "GET", "path": "/api/devverify/promote/verify", "desc": "验证转发结果"},
                {"method": "GET", "path": "/api/devverify/config/promote", "desc": "推广配置"},
                {"method": "GET", "path": "/api/devverify/config/gfiles", "desc": "gfiles配置"},
                {"method": "GET", "path": "/api/devverify/logs", "desc": "查日志"},
                {"method": "GET", "path": "/api/devverify/logs/tail", "desc": "最近日志"},
                {"method": "GET", "path": "/api/devverify/db/tables", "desc": "所有表"},
                {"method": "GET", "path": "/api/devverify/db", "desc": "表数据"},
                {"method": "POST", "path": "/api/devverify/db/query", "desc": "执行查询（body: {sql}）"},
                {"method": "POST", "path": "/api/devverify/create_chat", "desc": "创建群聊(自动拉bot)"},
                {"method": "POST", "path": "/api/devverify/send_message", "desc": "发消息(as_bot可选)"},
                {"method": "POST", "path": "/api/devverify/reset_poll", "desc": "重置要命令(强制重建PTB轮询,命令链路兜底)"},
                {"method": "POST", "path": "/api/devverify/send_file", "desc": "发文件(as_bot可选)"},
                {"method": "POST", "path": "/api/devverify/forward_message", "desc": "转发消息"},
                {"method": "POST", "path": "/api/devverify/add_user_to_chat", "desc": "拉人进群"},
                {"method": "POST", "path": "/api/devverify/delete_chat", "desc": "删除群"},
                {"method": "POST", "path": "/api/devverify/set_chat_photo", "desc": "设置群头像"},
                {"method": "POST", "path": "/api/devverify/create_download", "desc": "创建下载任务(跨插件)"},
                {"method": "POST", "path": "/api/devverify/promote_start", "desc": "开始推广转发(跨插件)"},
                {"method": "POST", "path": "/api/devverify/promote_stop", "desc": "停止推广转发(跨插件)"},
                {"method": "POST", "path": "/api/devverify/sc_save", "desc": "收藏转发(跨插件)"},
                {"method": "POST", "path": "/api/devverify/gm_ban", "desc": "封禁(群管理)"},
                {"method": "POST", "path": "/api/devverify/gm_unban", "desc": "解封(群管理)"},
                {"method": "POST", "path": "/api/devverify/gm_delete", "desc": "删消息(群管理)"},
                {"method": "POST", "path": "/api/devverify/gm_mute", "desc": "禁言(群管理)"},
            ],
        }}
