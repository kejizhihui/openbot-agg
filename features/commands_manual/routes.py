# -*- coding: utf-8 -*-
"""commands_manual 插件路由：6 本手册 Web 页面（7777 统一端口）。

与 gfiles/devverify 一致：插件在 register() 里调用 register_routes(manager.web_app)，
把页面挂到 core 的 7777 Web 服务上。

页面入口：
  /cmds        命令手册（主页）
  /cmds/dev    开发手册
  /cmds/guide  使用教程
  /cmds/deploy 部署手册
  /cmds/ops    运维备份
  /cmds/code   代码文件总览（结构汇总）
  /cmds/code2  代码文件总览（全量明细，逐文件）
  /cmds/assets/*  手册内截图（guide 使用）
"""
import os
from fastapi import FastAPI
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse

_BASE = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
_MAN = os.path.join(_BASE, "features", "commands_manual")
_ASS = os.path.join(_MAN, "assets")

_PAGES = {
    "": "commands.html",
    "dev": "dev.html",
    "guide": "guide.html",
    "deploy": "deploy.html",
    "ops": "ops.html",
    "code": "code.html",
    "code2": "code2.html",
}


def _page(name):
    path = os.path.join(_MAN, name)
    if not os.path.exists(path):
        return None
    return path


def register_routes(app: FastAPI):
    # 主页：命令手册（正式地址 /cmds；旧 /commands.html 302 归一）
    @app.get("/cmds", response_class=HTMLResponse)
    async def commands_manual_page():
        path = _page("commands.html")
        if not path:
            return JSONResponse({"error": "命令手册页面缺失", "message": "features/commands_manual/commands.html 不存在"})
        return FileResponse(path, headers={"Cache-Control": "no-cache, must-revalidate"})

    @app.get("/commands.html")
    async def commands_manual_alias():
        return RedirectResponse("/cmds", status_code=302)

    # 子页：dev / guide / deploy / ops
    for key, fname in _PAGES.items():
        if key == "":
            continue
        @app.get(f"/cmds/{key}", response_class=HTMLResponse)
        async def manual_subpage(fname=fname):
            path = _page(fname)
            if not path:
                return JSONResponse({"error": "手册页面缺失", "message": f"features/commands_manual/{fname} 不存在"})
            return FileResponse(path, headers={"Cache-Control": "no-cache, must-revalidate"})

    # 手册内截图（guide 引用 /cmds/assets/*）
    @app.get("/cmds/assets/{filename}", response_class=HTMLResponse)
    async def manual_asset(filename: str):
        safe = os.path.basename(filename)
        path = os.path.join(_ASS, safe)
        if not os.path.exists(path):
            return JSONResponse({"error": "资源缺失", "message": f"assets/{safe} 不存在"})
        return FileResponse(path)

    # [2026-12-07] 命令清单接口：现场扫各插件 help.txt（含 tmp_plugins），
    #   供 commands.html 的“全部命令 · 自动同步”区渲染，避免手册页再落后于插件。
    @app.get("/cmds/api/commands")
    async def commands_manual_list():
        try:
            from core.permission import collect_commands
            items = collect_commands()
        except Exception as e:
            return JSONResponse({"ok": False, "error": str(e), "items": []})
        return JSONResponse({"ok": True, "count": len(items), "items": items})
