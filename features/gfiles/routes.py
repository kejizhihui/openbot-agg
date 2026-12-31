# -*- coding: utf-8 -*-
"""gfiles 插件路由，注册到 core 统一 Web 服务。

合并原独立子进程 features/gfiles/web_server.py（:7777）的全部路由到 core web，
使面板与 bot 主进程同进程运行（不再单独开子进程、不再跨进程通信）。

页面读取位置：
  features/gfiles/{files,download,promote,index,web_shared.*}.html
  features/gm/gm.html
  features/admin/admin.html
"""
import os
from urllib.parse import parse_qs
from fastapi import Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse

_BASE = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
_GF = os.path.join(_BASE, "features", "gfiles")
_GM = os.path.join(_BASE, "features", "gm")
_ADM = os.path.join(_BASE, "features", "admin")

from features.gfiles import logic_download, logic_files, logic_promote, logic_auto_promote

# 群管理 / 权限管理（独立模块）：缺失时不阻塞路由注册
try:
    from features.gm import logic_gm
except Exception:
    logic_gm = None
try:
    from features.admin import logic_admin
except Exception:
    logic_admin = None


def _page(name, base=_GF):
    # 页面一律不缓存：改完 HTML 直接生效，避免手机浏览器拿旧副本（表现成"按钮没变/删不掉"）
    return FileResponse(os.path.join(base, name),
                        headers={"Cache-Control": "no-store, no-cache, must-revalidate, max-age=0",
                                 "Pragma": "no-cache"})


def _qs(request: Request):
    """复刻原子进程的 query 解析（parse_qs，取值均为 list）"""
    return parse_qs(request.url.query)


def _first(qs, key, default=""):
    return (qs.get(key) or [default])[0]


_ROUTES_REGISTERED = False


def reset_route_flag():
    """[FIX-20261212-R6] 供 core.reload_registry 在热重载摘除路由后调用：
    否则本模块的"已注册过"开关会挡住重新注册，页面全 404。"""
    global _ROUTES_REGISTERED
    _ROUTES_REGISTERED = False


def register_routes(app):
    # [FIX-20261209-B3] 热重载幂等：@app.get/@app.post 是即时注册，重复 register 会把同一批
    #   路由再塞一遍（旧的还不清），路由表越堆越大、新代码不一定生效。
    global _ROUTES_REGISTERED
    if _ROUTES_REGISTERED:
        print("[gfiles] 路由已注册过，跳过重复注册", flush=True)
        return
    _ROUTES_REGISTERED = True
    # ==================== 页面路由 ====================
    # [2026-12-08] 根路径改为 Web 导航页；群文件查询正式地址统一到 /qwjcxsm，
    #   旧地址一律 302 归一，避免"同一个页面挂好几个名字"。
    @app.get("/", response_class=HTMLResponse)
    async def root_nav():
        return _page("nav.html")

    @app.get("/qwjcxsm", response_class=HTMLResponse)
    async def files_page():
        return _page("files.html")

    @app.get("/files.html")
    async def files_alias():
        return RedirectResponse("/qwjcxsm", status_code=302)

    @app.get("/index.html")
    async def index_alias():
        return RedirectResponse("/qwjcxsm", status_code=302)

    @app.get("/xzrw", response_class=HTMLResponse)
    async def download_page():
        return _page("download.html")

    @app.get("/download.html")
    async def download_alias():
        return RedirectResponse("/xzrw", status_code=302)

    @app.get("/tgzf", response_class=HTMLResponse)
    async def promote_page():
        return _page("promote.html")

    @app.get("/promote.html")
    async def promote_alias():
        return RedirectResponse("/tgzf", status_code=302)

    @app.get("/ztzf", response_class=HTMLResponse)
    async def auto_promote_page():
        return _page("auto_promote.html")

    @app.get("/auto_promote.html")
    async def auto_promote_alias():
        return RedirectResponse("/ztzf", status_code=302)

    @app.get("/qungl", response_class=HTMLResponse)
    async def gm_page():
        if logic_gm is None:
            return JSONResponse({"error": "群管理模块未加载"})
        return _page("gm.html", _GM)

    @app.get("/admin", response_class=HTMLResponse)
    async def admin_page():
        if logic_admin is None:
            return JSONResponse({"error": "权限管理模块未加载"})
        return _page("admin.html", _ADM)

    @app.get("/admin.html")
    async def admin_alias():
        return RedirectResponse("/admin", status_code=302)

    # 共享组件（两页复用的统一样式/渲染）
    @app.get("/web_shared.css")
    async def css():
        return FileResponse(os.path.join(_GF, "web_shared.css"), media_type="text/css; charset=utf-8")

    @app.get("/web_shared.js")
    async def js():
        return FileResponse(os.path.join(_GF, "web_shared.js"), media_type="application/javascript; charset=utf-8")

    # ==================== GET API ====================
    @app.get("/api/data")
    async def api_data(request: Request):
        # [FIX-20261202-R8] 支持分页：下载页 2 秒轮询一次，默认只回最近 60 个任务
        qs = _qs(request)
        return logic_download.handle_data(
            limit=_first(qs, "limit", "60"),
            offset=_first(qs, "offset", "0"),
        )

    @app.get("/api/dl_files")
    async def api_dl_files(request: Request):
        """[FIX-20261229-C2] 任务详情·文件明细分页（200 唯一文件/页），替代原来"仅显示前 200 条"的死截断"""
        qs = _qs(request)
        return logic_download.load_job_files(
            _first(qs, "jid"),
            page=_first(qs, "page", "1"),
            size=_first(qs, "size", "200"),
        )

    @app.get("/api/status")
    async def api_status():
        """读取主进程真实 MTProto 连接状态（与 bot 同进程）。
        connected=已连接+已登录；not_logged_in=已连接但未登录；disconnected=网络断连。"""
        try:
            from core import watch_monitor
            mgr = getattr(watch_monitor, "_manager", None)
            c = mgr.mtproto_client.client if (mgr and mgr.mtproto_client) else None
            if not c or not c.is_connected():
                return {"mtproto": "disconnected"}
            try:
                auth = await c.is_user_authorized()
                return {"mtproto": "connected" if auth else "not_logged_in"}
            except Exception:
                return {"mtproto": "connected"}
        except Exception:
            return {"mtproto": "unknown"}

    @app.get("/api/groups")
    async def api_groups():
        return logic_files.get_groups()

    @app.get("/api/scan_speed")
    async def api_scan_speed():
        """读取当前扫描限速配置（来源 .env / os.environ）"""
        return logic_files.get_scan_speed()

    @app.get("/api/group_files")
    async def api_group_files(request: Request):
        qs = _qs(request)
        chat_id = _first(qs, "chat_id")
        if not chat_id:
            return JSONResponse({"error": "缺少 chat_id"})
        return logic_files.get_group_files(
            chat_id,
            page=_first(qs, "page", "1"),
            page_size=_first(qs, "page_size", "100"),
            q=_first(qs, "q"),
            kind=_first(qs, "kind", "all"),
            sort=_first(qs, "sort"),
            order=_first(qs, "order", "desc"),
            search_field=_first(qs, "search_field"),
            grouped_id=_first(qs, "grouped_id"),
            all_ids=_first(qs, "all_ids", "0"),
            dedup=_first(qs, "dedup", "0"),
        )

    @app.get("/api/scan")
    async def api_scan(request: Request):
        qs = _qs(request)
        chat_id = _first(qs, "chat_id")
        if not chat_id:
            return JSONResponse({"error": "缺少 chat_id"})
        return logic_files.scan(
            chat_id, _first(qs, "chat_name"), _first(qs, "mode", "full"),
            force=_first(qs, "force", "0"))

    @app.get("/api/scan_stop")
    async def api_scan_stop(request: Request):
        qs = _qs(request)
        chat_id = _first(qs, "chat_id")
        if not chat_id:
            return JSONResponse({"error": "缺少 chat_id"})
        return logic_files.stop_scan(chat_id)

    @app.get("/api/get_count")
    async def api_get_count(request: Request):
        qs = _qs(request)
        chat_id = _first(qs, "chat_id")
        if not chat_id:
            return JSONResponse({"error": "缺少 chat_id"})
        return logic_files.get_count(chat_id, _first(qs, "chat_name"))

    @app.get("/api/sync_dialogs")
    async def api_sync_dialogs():
        return logic_files.sync_dialogs()

    @app.get("/api/download")
    async def api_download(request: Request):
        qs = _qs(request)
        chat_id = _first(qs, "chat_id")
        if not chat_id:
            return JSONResponse({"error": "缺少 chat_id"})
        return logic_files.download(
            chat_id, _first(qs, "chat_name"),
            _first(qs, "msg_id", "0"), _first(qs, "file_name"),
            _first(qs, "document_id"), _first(qs, "file_size", "0"))

    @app.get("/api/requests")
    async def api_requests(request: Request):
        qs = _qs(request)
        req_id = _first(qs, "id")
        if not req_id:
            return JSONResponse({"error": "缺少 id"})
        return logic_files.get_request(req_id)

    # ---- 推广转发（logic_promote）----
    @app.get("/api/promote/configs")
    async def api_promote_configs():
        return logic_promote.get_configs()

    @app.get("/api/promote/tasks")
    async def api_promote_tasks(request: Request):
        qs = _qs(request)
        try:
            limit = int(_first(qs, "limit", "30"))
        except ValueError:
            limit = 30
        return logic_promote.get_tasks(limit)

    @app.get("/api/promote/preview")
    async def api_promote_preview(request: Request):
        qs = _qs(request)
        chat_id = _first(qs, "chat_id")
        if not chat_id:
            return JSONResponse({"error": "缺少 chat_id"})
        return logic_promote.preview(
            chat_id,
            page=max(1, int(_first(qs, "page", "1"))),
            page_size=min(200, max(10, int(_first(qs, "page_size", "50")))),
            kind=_first(qs, "kind", "all"),
            q=_first(qs, "q", "").strip(),
            search_field=_first(qs, "search_field"),
            all_ids=_first(qs, "all_ids") in ("1", "true"),
            dedup=_first(qs, "dedup") in ("1", "true"),
            grouped_id=_first(qs, "grouped_id"),
        )

    # ---- 自动推广转发（logic_auto_promote）----
    @app.get("/api/auto_promote/rules")
    async def api_auto_promote_rules():
        return logic_auto_promote.get_rules()
    @app.get("/api/gm/groups")
    async def api_gm_groups():
        if logic_gm is None:
            return JSONResponse({"error": "群管理模块未加载"})
        return logic_gm.get_groups()

    @app.get("/api/gm/logs")
    async def api_gm_logs(request: Request):
        if logic_gm is None:
            return JSONResponse({"error": "群管理模块未加载"})
        qs = _qs(request)
        return logic_gm.get_logs({
            "page": _first(qs, "page", "1"),
            "page_size": _first(qs, "page_size", "20"),
        })

    @app.get("/api/gm/req")
    async def api_gm_req(request: Request):
        if logic_gm is None:
            return JSONResponse({"error": "群管理模块未加载"})
        qs = _qs(request)
        req_id = _first(qs, "id")
        if not req_id:
            return JSONResponse({"error": "缺少 id"})
        return logic_gm.get_request(req_id)

    @app.get("/api/gm/bot_chats")
    async def api_gm_bot_chats(request: Request):
        if logic_gm is None:
            return JSONResponse({"error": "群管理模块未加载"})
        qs = _qs(request)
        refresh = _first(qs, "refresh") in ("1", "true")
        return logic_gm.get_bot_chats(refresh=refresh)

    # ---- 权限管理 API（features/admin/logic_admin）----
    @app.get("/api/admin/perms")
    async def api_admin_perms():
        if logic_admin is None:
            return JSONResponse({"error": "权限管理模块未加载"})
        return logic_admin.get_perms()

    @app.get("/api/admin/search")
    async def api_admin_search(request: Request):
        if logic_admin is None:
            return JSONResponse({"error": "权限管理模块未加载"})
        qs = _qs(request)
        return logic_admin.search_contacts(_first(qs, "q"))

    # ---- 自动转发记录（本规则产生的成功/失败/跳过明细）----
    @app.get("/api/auto_promote/logs")
    async def api_auto_logs(request: Request):
        qs = _qs(request)
        return logic_auto_promote.get_logs(
            {"limit": _first(qs, "limit", "200"),
             "cfg_id": _first(qs, "cfg_id", ""),
             "result": _first(qs, "result", "")})

    # ==================== POST API ====================
    _POST_GET = {
        "/api/promote/save": logic_promote.post_save,
        "/api/promote/delete": logic_promote.post_delete,
        "/api/promote/start": logic_promote.post_start,
        "/api/promote/stop": logic_promote.post_stop,
        "/api/promote/recall": logic_promote.post_recall,
        "/api/promote/retry": logic_promote.post_retry,
        "/api/promote/retry_fail": logic_promote.post_retry_fail,
        "/api/promote/delete_task": logic_promote.post_delete_task,
        "/api/promote/send": logic_promote.post_send,
        "/api/promote/cond_start": logic_promote.post_cond_start,
        "/api/auto_promote/save": logic_auto_promote.save,
        "/api/auto_promote/delete": logic_auto_promote.delete,
        "/api/auto_promote/set_state": logic_auto_promote.set_state,
        "/api/auto_promote/reset_count": logic_auto_promote.reset_count,
        "/api/auto_promote/logs_clear": logic_auto_promote.clear_logs,
        "/api/dl_task/stop": logic_download.post_stop,
        "/api/dl_task/continue": logic_download.post_continue,
        "/api/dl_task/retry": logic_download.post_retry,
        "/api/dl_task/delete": logic_download.post_delete,
        "/api/dl_task/batch": logic_download.post_batch,
        "/api/pose/parts": logic_download.post_pose_parts,
        "/api/pose/ignore": logic_download.post_pose_ignore,
        "/api/pose/rule": logic_download.post_pose_rule,
        "/api/dl_task/cleanup": logic_download.post_cleanup,
        "/api/download_batch": logic_files.download_batch,
        "/api/watch_toggle": logic_files.watch_toggle,
        "/api/scan_all_stats": logic_files.scan_all_stats,
        "/api/scan_one_stat": logic_files.scan_one_stat,
        "/api/download_by_link": logic_download.download_by_link,
        "/api/scan_speed": logic_files.save_scan_speed,
    }
    if logic_gm is not None:
        _POST_GET.update({
            "/api/gm/save": logic_gm.save,
            "/api/gm/delete": logic_gm.delete,
            "/api/gm/add": logic_gm.add_group,
            "/api/gm/join_chat": logic_gm.join_chat,
            "/api/gm/set_bot_name": logic_gm.set_bot_name,
            "/api/gm/set_user_name": logic_gm.set_user_name,
            "/api/gm/logs_clear": logic_gm.clear_logs,
        })
    if logic_admin is not None:
        _POST_GET["/api/admin/perms"] = logic_admin.save_perms

    for _path, _fn in _POST_GET.items():
        @app.post(_path)
        async def _post_handler(request: Request, _fn=_fn):
            try:
                body = await request.json()
            except Exception:
                body = {}
            return _fn(body)
