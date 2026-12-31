# -*- coding: utf-8 -*-
"""
【配置页路由】/setup（首次向导） + /settings（系统配置页） + 对应 API

由 bootstrap/web_server.py 统一注册（不依赖插件扫描时序），因此 SETUP 模式
（还没连 bot、没有 manager）下也能用。

页面：
    GET  /setup               首次向导（未配置时）；已配置则 302 /settings
    GET  /settings            系统配置页（受访问口令保护，由 core.web_server 中间件负责）
                              [2026-12-30] 页面不再有「重新进入 SETUP」入口，接口保留

接口：
    GET  /api/setup/state     是否需要配置 + 缺失项 + 已填值（脱敏）
    POST /api/setup/save      {"password":"...","password2":"...","values":{...}} 保存并自重启
    POST /api/setup/test      {"kind":"bot","values":{...}} 测试 BOT_TOKEN / 代理是否通
    GET  /api/settings/current 字段元数据 + 当前值（敏感脱敏）
    POST /api/settings/save   {"values":{...}} 只写白名单键，敏感键空值=不改
    POST /api/settings/reset  {"key":"..."} 单键恢复默认
    POST /api/settings/setup  重新进入 SETUP（bootstrap.done=false，值不动）
"""
import json
import logging
import os
import sys
import threading
import time

from fastapi import FastAPI, Request
from fastapi.responses import (
    FileResponse, JSONResponse, RedirectResponse, HTMLResponse, Response,
)

from core.config_store import (
    ConfigStore, FIELDS, GROUPS, DEFAULTS, FIELD_MAP, ALLOW_KEYS, mask_value,
)

logger = logging.getLogger(__name__)

_HERE = os.path.dirname(os.path.abspath(__file__))
_SETUP_PAGE = os.path.join(_HERE, "setup.html")
_SETTINGS_PAGE = os.path.join(_HERE, "settings.html")

_REGISTERED = False
_LOCK = threading.Lock()

# 立即生效的键（保存后无需重启）
_HOT = {k for k, f in FIELD_MAP.items() if f.get("apply") in ("instant", "hot")}


def _mask_disp(key: str, value: str, secret: bool) -> str:
    """敏感值脱敏显示。逗号分隔的多值（AI_API_KEY_LIST 之类）按元素逐个脱敏，
    否则整串会糊成一坨，页面上分不出第几个模型配哪把 Key。"""
    if not secret or not value:
        return value
    if "," in value:
        parts = [p.strip() for p in value.split(",") if p.strip()]
        return ",".join(mask_value(key, p) for p in parts)
    return mask_value(key, value)


def _needs_setup(store: ConfigStore) -> bool:
    """单一判据：缺必填 或 bootstrap 没完成"""
    return (not store.is_ready()) or (not store.is_bootstrap_done())


_LOOPBACK = ("127.0.0.1", "::1", "localhost")


def _setup_allowed(request: Request) -> bool:
    """/setup 与 /api/setup/* 被中间件放行（为了"还没口令时能设口令"），
    所以这里自己补一道门：只在"确实需要配置"时开放；已配置后必须带口令或本机回环，
    防止局域网里任何人都能把 bot token 改掉。"""
    try:
        if _needs_setup(ConfigStore()):
            return True
    except Exception:
        return True
    tok = (os.getenv("WEB_AUTH_TOKEN") or "").strip()
    auth = (request.headers.get("Authorization") or request.headers.get("X-Ob-Token") or "").strip()
    if tok and (auth == f"Bearer {tok}" or auth == tok or request.cookies.get("ob_token") == tok):
        return True
    host = request.client.host if request.client else ""
    return host in _LOOPBACK


def _masked_values(store: ConfigStore) -> dict:
    merged = store.read_merged()
    out = {}
    for k, v in merged.items():
        f = FIELD_MAP.get(k) or {}
        if (v or "").strip() == "":
            out[k] = ""
        elif f.get("secret"):
            out[k] = mask_value(k, v)
        else:
            out[k] = v
    return out


def _test_bot(token: str, proxy: str) -> dict:
    """调 Telegram getMe 验证 token（走配置里的代理；空=直连）"""
    import urllib.request
    token = (token or "").strip()
    if not token or ":" not in token:
        return {"ok": False, "error": "token 格式不对（应为 数字ID:密钥）"}
    proxy = (proxy or "").strip()
    handlers = []
    if proxy:
        handlers.append(urllib.request.ProxyHandler({"http": proxy, "https": proxy}))
    else:
        handlers.append(urllib.request.ProxyHandler({}))   # 显式直连，避免继承 socket 级代理
    opener = urllib.request.build_opener(*handlers)
    try:
        req = urllib.request.Request(f"https://api.telegram.org/bot{token}/getMe")
        with opener.open(req, timeout=15) as resp:
            data = json.loads(resp.read().decode("utf-8", "replace"))
        if data.get("ok"):
            r = data.get("result") or {}
            return {"ok": True, "username": r.get("username"), "id": r.get("id"),
                    "name": r.get("first_name")}
        return {"ok": False, "error": f"Telegram 拒绝: {data.get('description')}"}
    except Exception as e:
        return {"ok": False, "error": f"连不上 Telegram（{type(e).__name__}: {e}）——代理没配好或网不通"}


def _restart_process(delay: float = 1.2) -> None:
    """保存成功后重启进程。

    默认走"进程退出 → docker 按 restart 策略把容器拉起"：
    os.execv 原地替换在 Docker 20.10（群晖）上会让 containerd 的 task 状态陈旧，
    出现"inspect 说 running、docker exec 报 has stopped"的怪状（实测踩到）。
    想要旧的原地替换行为，置 OB_RESTART_MODE=execv（没有 restart 策略时用）。
    """
    def _do():
        time.sleep(delay)
        try:
            from core.singleton import release
            release()
        except Exception:
            pass
        mode = (os.getenv("OB_RESTART_MODE") or "exit").strip().lower()
        if mode == "execv":
            try:
                argv0 = sys.argv[0] if sys.argv and sys.argv[0].endswith(".py") else "main.py"
                argv = [sys.executable, os.path.abspath(argv0)] + list(sys.argv[1:])
                logger.warning(f"♻️ 配置已保存，进程自重启: {argv}")
                os.execv(sys.executable, argv)
            except Exception as e:
                logger.error(f"❌ 进程自重启失败（请手动 docker restart）: {e}")
            return
        logger.warning("♻️ 配置已保存，进程退出，等待容器按 restart 策略自动拉起")
        try:
            import logging as _lg
            _lg.shutdown()
        except Exception:
            pass
        os._exit(0)
    t = threading.Thread(target=_do, daemon=False)
    t.start()


def register_routes(app: FastAPI):
    global _REGISTERED
    with _LOCK:
        if _REGISTERED:
            return
        _REGISTERED = True

    # ------------------------------------------------ 页面
    @app.get("/setup")
    async def setup_page():
        st = ConfigStore()
        if not _needs_setup(st):
            return RedirectResponse("/settings", status_code=302)
        return FileResponse(_SETUP_PAGE)

    # 系统配置页：只保留配置读写 + 导入导出 + 重启；
    # [2026-12-30] 页面上不再提供「重新进入 SETUP」，接口 /api/settings/setup 保留但无 UI 入口。
    @app.get("/settings")
    async def settings_page():
        return FileResponse(_SETTINGS_PAGE)

    # ------------------------------------------------ 首次向导 API
    @app.get("/api/setup/state")
    async def api_setup_state(request: Request):
        if not _setup_allowed(request):
            return JSONResponse({"ok": False, "error": "已配置完成；要改账户信息去 /mtlogin → 账户配置；此接口已关闭"}, status_code=403)
        st = ConfigStore()
        return JSONResponse({
            "ok": True,
            "needs_setup": _needs_setup(st),
            "missing": st.missing_required(),
            "values": _masked_values(st),
            "config_path": st.path,
            "config_exists": st.exists(),
        })

    @app.post("/api/setup/test")
    async def api_setup_test(body: dict, request: Request):
        if not _setup_allowed(request):
            return JSONResponse({"ok": False, "error": "已配置完成，此接口已关闭"}, status_code=403)
        kind = str((body or {}).get("kind") or "bot")
        values = (body or {}).get("values") or {}
        proxy = values.get("PROXY") or ConfigStore().read_merged().get("PROXY", "")
        if kind == "bot":
            token = values.get("BOT_TOKEN") or ConfigStore().read_merged().get("BOT_TOKEN", "")
            return JSONResponse(await _run_blocking(_test_bot, token, proxy))
        return JSONResponse({"ok": False, "error": f"未知测试类型 {kind}"})

    @app.post("/api/setup/save")
    async def api_setup_save(body: dict, request: Request):
        if not _setup_allowed(request):
            return JSONResponse({"ok": False, "error": "已配置完成，此接口已关闭"}, status_code=403)
        body = body or {}
        pwd = str(body.get("password") or "").strip()
        pwd2 = str(body.get("password2") or "").strip()
        values = dict(body.get("values") or {})
        if len(pwd) < 4:
            return JSONResponse({"ok": False, "error": "访问口令至少 4 个字符"})
        if pwd != pwd2:
            return JSONResponse({"ok": False, "error": "两遍口令不一致"})
        values["WEB_AUTH_TOKEN"] = pwd
        st = ConfigStore()
        res = st.save(values, mark_bootstrap=True)
        if not res.get("ok"):
            return JSONResponse({"ok": False, "error": "；".join(
                f"{e['key']}: {e['reason']}" for e in res.get("errors", []))})
        missing = st.missing_required()
        if missing:
            return JSONResponse({"ok": False, "error": "还缺必填项：" + "、".join(missing),
                                 "missing": missing})
        _restart_process(1.2)
        return JSONResponse({"ok": True, "restart": True,
                             "msg": "配置已保存，进程正在自重启进入运行模式（约 5~10 秒）"})

    # ------------------------------------------------ 配置页 API
    @app.get("/api/settings/current")
    async def api_settings_current(plain: int = 0):
        """plain=1 返回敏感项真实值（页面要能直接看、直接改）；默认仍脱敏。"""
        st = ConfigStore()
        merged = st.read_merged()
        fields = []
        for f in FIELDS:
            k = f.get("key")
            if not k:
                continue
            v = merged.get(k, "")
            secret = bool(f.get("secret"))
            fields.append({
                "key": k, "group": f.get("group", "system"), "sub": f.get("sub", ""),
                "label": f.get("label", k),
                "type": f.get("type", "text"), "required": bool(f.get("required")),
                "secret": secret, "readonly": bool(f.get("readonly")),
                "apply": f.get("apply", "restart"), "help": f.get("help", ""),
                "rec": f.get("rec", ""), "range": f.get("range", ""),
                "detail": f.get("detail", ""),
                "default": DEFAULTS.get(k, ""),
                "value": "" if (v or "") == "" else (
                    v if (plain or not secret) else _mask_disp(k, v, secret)),
                "set": bool((v or "").strip()),
            })
        return JSONResponse({
            "ok": True, "groups": GROUPS, "fields": fields,
            "needs_setup": _needs_setup(st), "missing": st.missing_required(),
            "config_path": st.path,
        })

    @app.get("/api/settings/runtime")
    async def api_settings_runtime():
        """当前进程里「真正在用的值」（模块级常量），用于验证热更新是否真的生效。"""
        import importlib
        spec = {
            "core.download_engine": ["DL_BATCH_SIZE", "DL_RETRY_COUNT", "DL_API_TIMEOUT", "DL_CHUNK_MIN_SIZE_MB", "DL_STUCK_TIMEOUT"],
            "core.web_bridge": ["STAT_CONCURRENT", "REQ_HEARTBEAT_SECONDS", "REQ_STALE_SECONDS"],
            "core.context": ["DRAIN_HOOK_TIMEOUT"],
            "core.config_store": ["BAK_KEEP"],
            "features.gfiles.promote_engine": ["CHECK_EVERY", "FETCH_BATCH", "UNIT_RPC_TIMEOUT"],
            "features.gfiles.promote_manager": ["STALL_SEC_SEND", "STALL_SEC_SCAN"],
            "features.gfiles.dialog_sync": ["DEFAULT_REFRESH_MIN"],
            "features.devverify.self_check": ["CHECK_INTERVAL"],
            "features.devverify.ai_client": ["MAX_TOOL_ROUNDS", "MAX_TOOL_RESULT_CHARS"],
            "features.mtproto.web_login": ["QR_IDLE_STOP"],
            "features.admin.admin_manager": ["CZ_TTL", "CZ_QUIET_SEC"],
            "features.assets.routes": ["MAX_UPLOAD", "MAX_PKG_ZIP", "MAX_PKG_FILES"],
        }
        out = {}
        for mod, names in spec.items():
            try:
                m = importlib.import_module(mod)
            except Exception as e:
                out[mod] = {"error": str(e)}
                continue
            out[mod] = {n: getattr(m, n, None) for n in names}
        return JSONResponse({"ok": True, "runtime": out})

    @app.post("/api/settings/save")
    async def api_settings_save(body: dict):
        values = dict((body or {}).get("values") or {})
        # 敏感键空值 = 页面没动它，不当成"清空"
        cleaned = {}
        for k, v in values.items():
            f = FIELD_MAP.get(k) or {}
            s = "" if v is None else str(v).strip()
            if f.get("secret") and s == "":
                continue
            cleaned[k] = s
        if not cleaned:
            return JSONResponse({"ok": True, "msg": "没有需要修改的项", "effects": []})
        st = ConfigStore()
        res = st.save(cleaned)
        if not res.get("ok"):
            return JSONResponse({"ok": False, "error": "；".join(
                f"{e['key']}: {e['reason']}" for e in res.get("errors", []))})
        written = list(res.get("written", []))
        # 热更新：把新值刷进 os.environ / manager.config / 各模块常量
        try:
            from core.config_runtime import refresh_all
            refresh_all("保存配置")
        except Exception as e:
            logger.warning(f"配置热更新失败（不影响已保存的值）: {e}")
        effects = []
        hot = [k for k in written if k in _HOT]
        need_restart = [k for k in written if k not in _HOT]
        if hot:
            effects.append("已立即生效：" + "、".join(hot))
        if need_restart:
            effects.append("需重启才生效：" + "、".join(need_restart))
        return JSONResponse({"ok": True, "written": written, "effects": effects,
                             "hot": hot, "restart": need_restart})

    @app.post("/api/settings/ai/save")
    async def api_settings_ai_save(body: dict):
        """AI 模型列表专用保存：支持 1~N 个模型（1 个也行、几十个也行）。

        body = {"models":[{"model":"glm-4-flash","base":"https://...","key":"..."}]}
        - 第 1 个＝首选，其余＝备用（按顺序兜底）
        - key 给空串 = "没改过"，服务端按位置继承旧 Key（页面上只有掩码，不能拿掩码写回）
        - base 给空串 = 按位置/同名继承旧地址，仍然空就沿用第 1 个模型
        """
        st = ConfigStore()
        cur = st.read_merged()

        def _sp(k):
            return [x.strip() for x in (cur.get(k) or "").split(",") if x.strip()]

        old = [((cur.get("AI_MODEL") or "").strip(),
                (cur.get("AI_BASE_URL") or "").strip(),
                (cur.get("AI_API_KEY") or "").strip())]
        ml, bl, kl = _sp("AI_MODEL_LIST"), _sp("AI_BASE_URL_LIST"), _sp("AI_API_KEY_LIST")
        for i, m in enumerate(ml):
            old.append((m,
                        bl[i] if i < len(bl) else old[0][1],
                        kl[i] if i < len(kl) else old[0][2]))

        rows = []
        for idx, it in enumerate((body or {}).get("models") or []):
            if not isinstance(it, dict):
                continue
            m = str(it.get("model") or "").strip()
            if not m:
                continue
            b = str(it.get("base") or "").strip()
            k = str(it.get("key") or "").strip()
            if not k:
                # 先按位置继承（改名也还是原来那条 Key）
                if idx < len(old) and old[idx][2]:
                    k = old[idx][2]
                else:
                    for om, ob, ok in old:
                        if om == m and ok:
                            k = ok
                            break
            if not b:
                if idx < len(old) and old[idx][1]:
                    b = old[idx][1]
                else:
                    for om, ob, ok in old:
                        if om == m and ob:
                            b = ob
                            break
            rows.append([m, b, k])

        if not rows:
            return JSONResponse({"ok": False, "error": "至少要填一个模型名"})
        b0, k0 = rows[0][1], rows[0][2]
        for r in rows:
            if not r[1]:
                r[1] = b0
            if not r[2]:
                r[2] = k0
        if not rows[0][1] or not rows[0][2]:
            return JSONResponse({"ok": False, "error": "第 1 个模型（首选）必须有接口地址和 Key"})

        vals = {
            "AI_MODEL": rows[0][0], "AI_BASE_URL": rows[0][1], "AI_API_KEY": rows[0][2],
            "AI_MODEL_LIST": ",".join(r[0] for r in rows[1:]),
            "AI_BASE_URL_LIST": ",".join(r[1] for r in rows[1:]),
            "AI_API_KEY_LIST": ",".join(r[2] for r in rows[1:]),
        }
        res = st.save(vals)
        if not res.get("ok"):
            return JSONResponse({"ok": False, "error": "；".join(
                f"{e['key']}: {e['reason']}" for e in res.get("errors", []))})
        logger.info(f"AI 模型列表已保存：{len(rows)} 个（首选 {rows[0][0]}）")
        try:
            from core.config_runtime import refresh_all
            refresh_all("保存 AI 模型")
        except Exception as e:
            logger.warning(f"AI 配置热更新失败（不影响已保存的值）: {e}")
        return JSONResponse({
            "ok": True, "count": len(rows), "written": res.get("written", []),
            "effects": ["AI 配置已保存并立即生效（下次 /ai 调用即用新的模型/地址/Key）"],
        })

    @app.post("/api/settings/reset")
    async def api_settings_reset(body: dict):
        key = str((body or {}).get("key") or "")
        if key not in ALLOW_KEYS:
            return JSONResponse({"ok": False, "error": "不是可配置项"})
        st = ConfigStore()
        res = st.save({key: DEFAULTS.get(key, "")})
        if not res.get("ok"):
            return JSONResponse({"ok": False, "error": str(res.get("errors"))})
        try:
            from core.config_runtime import refresh_all
            refresh_all("恢复默认值 " + key)
        except Exception as e:
            logger.warning(f"恢复默认后热更新失败: {e}")
        return JSONResponse({"ok": True, "msg": f"{key} 已恢复默认值",
                             "needs_restart": key not in _INSTANT})

    @app.post("/api/settings/setup")
    async def api_settings_setup(body: dict):
        st = ConfigStore()
        st.enter_setup()
        _restart_process(1.2)
        return JSONResponse({"ok": True, "restart": True,
                             "msg": "已切回 SETUP：重启后打开 /setup 重新配置（现有值保留）"})

    # ------------------------------------------------ 配置导入 / 导出（通用 txt）
    @app.get("/api/settings/export")
    async def api_settings_export(mask: int = 0):
        """把当前生效配置导成 KEY=VALUE 的 txt（与 .env 同构，能直接导回来）。
        mask=1 时敏感值脱敏，只用于发给别人看结构。"""
        st = ConfigStore()
        merged = st.read_merged()
        fn = "openbot-config-" + time.strftime("%Y%m%d-%H%M%S") + ".txt"
        out = [
            "# OpenBot 配置导出 " + time.strftime("%Y-%m-%d %H:%M:%S"),
            "# 格式：KEY=VALUE，一行一个；# 开头是注释；可粘贴到 POST /api/settings/import 恢复（页面请在 /mtlogin 账户配置里改）",
            "# 换机器 / 重建容器时把这份 txt 导进去，就等于把配置恢复回来",
            ("# 已脱敏(mask=1)：敏感值只剩首尾 4 位，只能看结构，导回去不作数" if mask
             else "# ⚠️ 含 BOT_TOKEN / API_HASH / AI_API_KEY 等敏感明文，别外传"),
        ]
        for g in GROUPS:
            ks = [f.get("key") for f in FIELDS
                  if f.get("group") == g.get("id") and f.get("key")]
            if not ks:
                continue
            out.append("")
            out.append("# ---- " + str(g.get("title") or g.get("id")) + " ----")
            for k in ks:
                v = merged.get(k, "")
                if mask and (FIELD_MAP.get(k) or {}).get("secret") and (v or "").strip():
                    v = mask_value(k, v)
                out.append(k + "=" + str(v))
        txt = "\n".join(out) + "\n"
        return Response(content=txt.encode("utf-8"),
                        media_type="text/plain; charset=utf-8",
                        headers={"Content-Disposition": 'attachment; filename="' + fn + '"',
                                 "Cache-Control": "no-store"})

    @app.post("/api/settings/import")
    async def api_settings_import(body: dict):
        """按 KEY=VALUE 的 txt 覆盖配置：只认已知键，空值=清回默认；
        导入后必填项会缺的话整批回滚，不落半套配置。"""
        text = str((body or {}).get("text") or "")
        parsed, unknown, skipped = {}, [], []
        for ln, raw in enumerate(text.splitlines(), 1):
            s = raw.strip()
            if not s or s.startswith("#") or s.startswith(";") or s.startswith("//"):
                continue
            if "=" not in s:
                skipped.append(ln)
                continue
            k, v = s.split("=", 1)
            k = k.strip().upper()
            v = v.strip()
            if len(v) >= 2 and v[0] == v[-1] and v[0] in ("'", '"'):
                v = v[1:-1]
            if k not in FIELD_MAP:
                unknown.append(k)
                continue
            parsed[k] = v
        if not parsed:
            return JSONResponse({"ok": False,
                                 "error": "没解析到任何 KEY=VALUE 行（要求一行一个 KEY=VALUE）"})
        st = ConfigStore()
        prev = st.read_values()
        res = st.save(dict(parsed))
        if not res.get("ok"):
            return JSONResponse({"ok": False, "error": "；".join(
                f"{e['key']}: {e['reason']}" for e in res.get("errors", []))})
        miss = st.missing_required()
        if miss:
            st.save(prev)   # 整批回滚到导入前
            return JSONResponse({"ok": False,
                                 "error": "导入后必填项会缺失（" + "、".join(miss) + "），已整体回滚，现有配置未动"})
        need = [k for k in res.get("written", []) if k not in _INSTANT]
        return JSONResponse({
            "ok": True, "written": res.get("written", []),
            "unknown": sorted(set(unknown)), "skipped_lines": skipped,
            "needs_restart": bool(need),
            "msg": "已导入 " + str(len(parsed)) + " 项配置",
        })

    @app.post("/api/settings/restart")
    async def api_settings_restart():
        """只重启进程（容器按 restart 策略拉起），用于导入配置后让它生效。"""
        _restart_process(1.2)
        return JSONResponse({"ok": True, "restart": True,
                             "msg": "进程正在重启，约 5~10 秒后自动回来"})


async def _run_blocking(fn, *args):
    """把阻塞型网络调用丢线程池，别卡 FastAPI 事件循环"""
    import asyncio
    loop = asyncio.get_event_loop()
    try:
        return await loop.run_in_executor(None, lambda: fn(*args))
    except Exception as e:
        return {"ok": False, "error": f"{type(e).__name__}: {e}"}
