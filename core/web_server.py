import os
from urllib.parse import quote

from fastapi import FastAPI, Request
from fastapi.responses import RedirectResponse, HTMLResponse, JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware

app = FastAPI(title="OpenBot Core Web")

# 路由由插件自己注册（插件加载时调用 register_web_routes(app)）
# 不再在core层直接import features，避免反向依赖
# 根路由已由 features/gfiles/routes.py 提供（"/" → 群文件查询面板）


# ===================== Web 访问鉴权（v5.1） =====================
# 机制：
#   - 仅当 .env 配置了 WEB_AUTH_TOKEN 才启用 token 校验；未配置 token 时非回环请求默认拒绝（403）
#   - 本机回环(127.0.0.1 / ::1)放行：devverify AI 工具等内部通道都走 127.0.0.1:7777，
#     不能锁死；同时本机用 bot 也不受影响
#   - 外部（局域网/公网）访问：
#       /api/*  -> 必须带 Authorization: Bearer <token> 或 X-Ob-Token: <token>，否则 401
#       Web页面 -> 必须带 cookie ob_token=<token>，否则 302 到 /login 口令页
#   - /login：GET 出口令表单，POST 校验，正确则种 cookie 并跳回
WEB_TOKEN_COOKIE = "ob_token"


def _web_token():
    return os.getenv("WEB_AUTH_TOKEN", "").strip() or None


def _is_local(host, request=None):
    """判断是否为本机回环。
    [FIX-20261024-C-02] 收紧：检测到 X-Forwarded-For / X-Real-IP 请求头时（反代场景），
    request.client.host 可能被伪造成 127.0.0.1，此时一律走 token 校验，不信任回环判断。"""
    if request is not None:
        fwd = request.headers.get("X-Forwarded-For", "") or request.headers.get("X-Real-IP", "")
        if fwd:
            return False
    return host in ("127.0.0.1", "::1", "localhost")


# [2026-12-30] SETUP 向导放行：首次配置时还没有口令，必须能从局域网直接进 /setup 设口令。
#   路由自身会判断"是否已完成配置"，已完成的一律 302 到 /settings（受口令保护），所以放行无害。
SETUP_PATHS = ("/setup", "/api/setup")


def _is_setup_path(path: str) -> bool:
    return any(path == p or path.startswith(p + "/") for p in SETUP_PATHS)


class _AuthMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        host = request.client.host if request.client else ""
        token = _web_token()
        # SETUP 向导放行（未配置口令时必须能进来设口令；已配置时由路由自己拦）
        if _is_setup_path(request.url.path):
            return await call_next(request)
        # [2026-12-30] 还在 SETUP（没有口令）时，根路径直接送向导，别给人一个 403 白页
        if not token and request.url.path in ("/", ""):
            try:
                from core.config_store import ConfigStore
                if not ConfigStore().is_bootstrap_done():
                    return RedirectResponse("/setup", status_code=302)
            except Exception:
                pass
        # [FIX-20261024-C-02] 代码侧默认拒绝：无 WEB_AUTH_TOKEN 配置时，非回环请求一律拒绝，
        # 不再"未配置口令全放行"。回环请求仍放行（内部通道如 devverify AI 工具走 127.0.0.1）。
        if _is_local(host, request):
            return await call_next(request)
        if not token:
            # 未配置 token 且非回环：默认拒绝一切请求
            return JSONResponse({"error": "forbidden", "message": "Web 服务未配置访问口令，拒绝外部访问"}, status_code=403)
        path = request.url.path
        if path == "/login":
            return await call_next(request)          # 登录页本身放行
        if path.startswith("/api/"):
            # /api/* 凭证：Authorization Bearer / X-Ob-Token / 登录 cookie 三者任一即可
            auth = request.headers.get("Authorization", "") or request.headers.get("X-Ob-Token", "")
            if auth in (f"Bearer {token}", token) or request.cookies.get(WEB_TOKEN_COOKIE) == token:
                return await call_next(request)
            return JSONResponse({"error": "unauthorized", "message": "缺少访问口令"}, status_code=401)
        if request.cookies.get(WEB_TOKEN_COOKIE) == token:
            return await call_next(request)
        # 外部 Web 页面未登录 → 去口令页（带 next 回跳）
        return RedirectResponse(f"/login?next={quote(path)}", status_code=302)


app.add_middleware(_AuthMiddleware)


# [2026-12-30] 所有 HTML 页面强制不缓存：改完页面手机上点刷新就是新的，
# 否则浏览器留着旧副本，会出现"按钮没变/删不掉/看不到新功能"这种假故障。
@app.middleware("http")
async def _no_cache_html(request, call_next):
    resp = await call_next(request)
    try:
        if "text/html" in (resp.headers.get("content-type", "") or ""):
            resp.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
            resp.headers["Pragma"] = "no-cache"
    except Exception:
        pass
    return resp

_LOGIN_HTML = """<!doctype html><html lang="zh"><meta charset="utf-8">
<title>OpenBot 访问口令</title>
<meta name="viewport" content="width=device-width,initial-scale=1">
<body style="margin:0;font-family:system-ui,sans-serif;background:#0f172a;color:#e2e8f0;display:flex;align-items:center;justify-content:center;height:100vh">
<form method="post" action="login" style="background:#1e293b;padding:28px 32px;border-radius:12px;box-shadow:0 8px 30px rgba(0,0,0,.4);width:300px">
<h2 style="margin:0 0 16px;font-size:18px">OpenBot 管理面板</h2>
<input type="hidden" name="next" value="">
<input name="token" type="text" autocomplete="off" autocapitalize="off" autocorrect="off" spellcheck="false" required placeholder="输入访问口令"
 style="width:100%;box-sizing:border-box;padding:10px 12px;border-radius:8px;border:1px solid #334155;background:#0f172a;color:#e2e8f0;margin-bottom:12px">
<button style="width:100%;padding:10px;border:0;border-radius:8px;background:#2563eb;color:#fff;font-size:15px;cursor:pointer">进入</button>
</form></body></html>
"""


@app.get("/login")
async def login_page(request: Request):
    nxt = request.query_params.get("next", "")
    safe = nxt if nxt.startswith("/") and not nxt.startswith("//") else ""
    return HTMLResponse(_LOGIN_HTML.replace('name="next" value=""', f'name="next" value="{quote(safe)}"'))


@app.post("/login")
async def login_submit(request: Request):
    # 不用 FastAPI Form（避免依赖 python-multipart，镜像未装），直接解析表单体
    from urllib.parse import parse_qs
    raw = (await request.body()).decode("utf-8", "ignore")
    d = parse_qs(raw)
    token = (d.get("token") or [""])[0]
    nxt = (d.get("next") or [""])[0]
    if token and token == _web_token():
        target = nxt if nxt.startswith("/") and not nxt.startswith("//") else "/"
        resp = RedirectResponse(url=target, status_code=302)
        # [FIX-20261024-C-02] cookie 加 samesite="strict"；HTTPS 时加 secure
        resp.set_cookie(WEB_TOKEN_COOKIE, token, httponly=True, max_age=30 * 24 * 3600,
                        samesite="strict", secure=(request.url.scheme == "https"))
        return resp
    return HTMLResponse(_LOGIN_HTML.replace('name="next" value=""', f'name="next" value="{quote(nxt)}"') + "<p style='text-align:center;color:#f87171'>口令错误</p>")


if __name__ == "__main__":
    import uvicorn
    # [FIX-20261024-A-21] 调试入口绑 127.0.0.1，避免直接暴露公网
    uvicorn.run(app, host="127.0.0.1", port=7777)
