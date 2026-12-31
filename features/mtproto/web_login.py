# -*- coding: utf-8 -*-
"""
【网页版 MTProto 登录】/mtlogin

为什么要有它：
    Telegram 会扫描聊天里的登录码，一旦发现码被发进任何聊天（包括发给机器人），
    就把这条码标记为 "previously shared by your account"，之后 sign_in 一律拒绝：
    "The code was entered correctly, but sign in was not allowed,
     because this code was previously shared by your account."
    所以手机号/验证码/二级密码都改到网页里输入，码不经过 Telegram 消息通道。

路由清单（全部挂在 core 统一 web，端口同主 web；口令沿用 /login 那把 WEB_AUTH_TOKEN）：
    GET  /mtlogin                      登录页（/cmds 同款深色，扫码 / 验证码 / 会话备份 三页签）
    GET  /mtlogin/qr.js                二维码渲染库（本地文件，不联网）
    POST /api/mtlogin/state            登录状态 + session 文件信息 + 流程步骤
    POST /api/mtlogin/send             发验证码      {"phone": "+86..."}
    POST /api/mtlogin/code             提交验证码    {"code": "123456"}
    POST /api/mtlogin/pass             提交二级密码  {"password": "..."}
    POST /api/mtlogin/qr/start         生成二维码
    POST /api/mtlogin/qr/poll          轮询扫码状态
    POST /api/mtlogin/qr/pass           扫码后需要二级密码时提交  {"password": "..."}
    POST /api/mtlogin/qr/cancel        取消扫码
    GET  /api/mtlogin/session/export   下载 sessions/openbot.session
    POST /api/mtlogin/session/import   上传替换 session 文件（原始字节 body）
    POST /api/mtlogin/logout           退出登录 / 换号（服务端注销 + 重建客户端）
"""
import asyncio
import logging
import os
import shutil
import time
from datetime import datetime, timezone

from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse
from telethon.errors import SessionPasswordNeededError

from core.client_ops import READ_TIMEOUT
from core.context import get_manager

from .login_manager import (
    _normalize_phone,
    _mask_phone,
    _send_code,
    _code_type_name,
    _err_line,
    post_login_hook,
)

logger = logging.getLogger(__name__)

_HERE = os.path.dirname(os.path.abspath(__file__))
_PAGE = os.path.join(_HERE, "login.html")
_QRJS = os.path.join(_HERE, "qrcode.min.js")

# 验证码流程状态（内存，TTL 10 分钟）
_TTL = 600.0
ST = {"step": None, "phone": None, "hash": None, "ts": 0.0}

# 扫码状态
QR = {"qr": None, "task": None, "status": "idle", "err": None, "user": None, "poll_ts": 0.0}
# 页面多久没来轮询就停止自动换码（避免用户关了页面还在后台无限申请 token）
QR_IDLE_STOP = float(os.getenv("QR_IDLE_STOP", "90"))
def _st_expired() -> bool:
    if not ST["step"]:
        return True
    return (time.time() - ST["ts"]) > _TTL


def _st_reset() -> None:
    ST.update({"step": None, "phone": None, "hash": None, "ts": 0.0})


def _qr_reset() -> None:
    QR.update({"qr": None, "task": None, "status": "idle", "err": None, "user": None, "poll_ts": 0.0})


def _qr_left(qr) -> int:
    """二维码剩余秒数（qr.expires 是带时区的 datetime）"""
    try:
        return max(0, int((qr.expires - datetime.now(tz=timezone.utc)).total_seconds()))
    except Exception:
        return 0


def _sess_path(cw) -> str:
    base = getattr(cw, "session_path", "sessions/openbot") if cw else "sessions/openbot"
    return base + ".session"


def _user_dict(me) -> dict:
    return {
        "id": getattr(me, "id", None),
        "first_name": getattr(me, "first_name", "") or "",
        "last_name": getattr(me, "last_name", "") or "",
        "username": getattr(me, "username", "") or "",
        "phone": "+" + (getattr(me, "phone", "") or ""),
    }


def _err(e: Exception) -> str:
    txt = str(e) or type(e).__name__
    name = type(e).__name__
    low = txt.lower()
    if "shared" in low or "previously" in low:
        return "这条码被判“已在别处共享”（发进过聊天），只能重新发一条新的"
    if name == "PhoneCodeExpiredError":
        return "验证码已过期，或被后来的发码自动作废，请重新发送"
    if name == "PhoneCodeInvalidError":
        return "验证码不正确"
    if name == "SessionPasswordNeededError":
        return "需要二级密码"
    if name == "PasswordHashInvalidError":
        return "二级密码不正确"
    if name == "FloodWaitError":
        return f"触发 Telegram 限流，等 {getattr(e, 'seconds', '?')} 秒再试"
    if name == "AuthKeyDuplicatedError":
        return "会话被 Telegram 判定重复使用而作废，需要用新 session 重新登录"
    if name == "ApiIdInvalidError":
        return "API_ID / API_HASH 与这条会话不匹配"
    return f"{name}: {txt.split('(caused by')[0].strip()[:120]}"


async def _run(fn):
    """把 MTProto 操作投递回主进程 loop（Telethon 绑定主 loop，不能在 FastAPI loop 里 await）"""
    mgr = get_manager()
    if not mgr or not getattr(mgr, "mtproto_client", None):
        return {"ok": False, "error": "主进程未就绪"}
    loop = getattr(mgr, "loop", None)
    if loop is None:
        return {"ok": False, "error": "主进程事件循环未就绪"}
    try:
        fut = asyncio.run_coroutine_threadsafe(fn(mgr), loop)
        return await asyncio.wait_for(asyncio.wrap_future(fut), timeout=90)
    except asyncio.TimeoutError:
        return {"ok": False, "error": "超时（90s），可能被下载监听占用连接锁"}
    except Exception as e:
        return {"ok": False, "error": _err(e)}


# ---------------------------------------------------------------- 扫码后台
async def _qr_worker(mgr, cw, qr) -> None:
    """等扫码：过期自动换新，扫完（可能还要二级密码）就收尾。跑在主进程 loop 里。"""
    try:
        while True:
            try:
                await qr.wait(timeout=max(2, _qr_left(qr)))
            except asyncio.TimeoutError:
                if QR.get("qr") is not qr:
                    return
                if time.time() - QR.get("poll_ts", 0.0) > QR_IDLE_STOP:
                    QR.update({"status": "idle", "qr": None})
                    logger.info("[WebLogin] 页面已无轮询，停止自动换码（省得后台一直申请 token）")
                    return
                try:
                    await qr.recreate()
                except Exception as e:
                    QR.update({"status": "error", "err": _err(e)})
                    logger.error(f"[WebLogin] 二维码换新失败: {_err_line(e)}")
                    return
                QR["status"] = "waiting"
                logger.info("[WebLogin] 二维码过期，已自动换一张")
                continue
            except SessionPasswordNeededError:
                # 开了两步验证的号：状态置 need_password，由页面上的普通输入框收密码
                QR["status"] = "need_password"
                logger.info("[WebLogin] 扫码已确认，账号开了两步验证，等页面填密码")
                return
            except Exception as e:
                QR.update({"status": "error", "err": _err(e)})
                logger.error(f"[WebLogin] 扫码等待失败: {_err_line(e)}")
                return

            # 扫码成功
            try:
                await post_login_hook(mgr, cw.client)
            except Exception as e:
                logger.warning(f"[WebLogin] 扫码登录后收尾失败: {_err_line(e)}")
            try:
                me = await asyncio.wait_for(cw.client.get_me(), timeout=READ_TIMEOUT)
                QR["user"] = _user_dict(me)
                logger.info(f"[WebLogin] 扫码登录成功 id={me.id}")
            except Exception:
                pass
            QR.update({"status": "done", "err": None})
            return
    except asyncio.CancelledError:
        logger.info("[WebLogin] 扫码等待已取消")
        raise


# ---------------------------------------------------------------- 路由
def register_routes(app: FastAPI):
    # ===== 页面 =====
    @app.get("/mtlogin")
    async def mtlogin_page():
        return FileResponse(_PAGE)

    @app.get("/mtlogin/qr.js")
    async def mtlogin_qrjs():
        return FileResponse(_QRJS, media_type="application/javascript")

    # ===== 状态 =====
    @app.post("/api/mtlogin/state")
    async def api_state():
        mgr = get_manager()
        cw = getattr(mgr, "mtproto_client", None) if mgr else None
        sess = {"exists": False, "size": 0, "mtime": ""}
        p = _sess_path(cw)
        try:
            stt = os.stat(p)
            sess = {"exists": True, "size": stt.st_size,
                    "mtime": time.strftime("%Y-%m-%d %H:%M", time.localtime(stt.st_mtime))}
        except Exception:
            pass

        async def job(mgr):
            cw = mgr.mtproto_client
            auth = await cw.is_authorized()
            out = {"authorized": auth}
            if auth:
                try:
                    me = await asyncio.wait_for(cw.client.get_me(), timeout=READ_TIMEOUT)
                    out["user"] = _user_dict(me)
                except Exception:
                    pass
            return out

        res = await _run(job)
        qr = QR.get("qr")
        return JSONResponse({
            "ok": res.get("ok", True),
            "authorized": res.get("authorized", False),
            "user": res.get("user"),
            "error": res.get("error"),
            "session": sess,
            "port": os.getenv("WEB_PORT", "7777"),
            "step": ST["step"],
            "phone": _mask_phone(ST["phone"]) if ST["phone"] else None,
            "expired": _st_expired(),
            "qr": {"status": QR.get("status"), "err": QR.get("err"),
                   "url": qr.url if qr else None,
                   "expires_in": _qr_left(qr) if qr else 0,
                   "user": QR.get("user")},
        })

    # ===== 验证码 =====
    @app.post("/api/mtlogin/send")
    async def api_send(body: dict):
        phone, hint = _normalize_phone(str(body.get("phone") or ""))
        if hint == "bad":
            return JSONResponse({"ok": False, "error": "号码格式不对：要带国家码，例如 +8613800000000"})
        if hint == "suspect":
            return JSONResponse({"ok": False, "error": "这是 11 位、1 开头的号码，会被当成 +1 号段。中国号请明确写成 +86 开头"})

        async def job(mgr):
            cw = mgr.mtproto_client
            if not await cw.ensure_connected(timeout=15):
                return {"ok": False, "error": "MTProto 连接失败（检查代理/网络）"}
            try:
                sc = await _send_code(cw.client, phone)
            except Exception as e:
                logger.error(f"[WebLogin] 发码失败 {_mask_phone(phone)}: {_err_line(e)}")
                return {"ok": False, "error": _err(e)}
            ST.update({"step": "code", "phone": phone, "hash": sc.phone_code_hash, "ts": time.time()})
            logger.info(f"[WebLogin] 已发码至 {_mask_phone(phone)} type={type(sc.type).__name__}")
            return {"ok": True, "step": "code", "phone": _mask_phone(phone),
                    "deliver": _code_type_name(sc),
                    "msg": f"验证码已发送至 {_mask_phone(phone)}"}

        return JSONResponse(await _run(job))

    @app.post("/api/mtlogin/code")
    async def api_code(body: dict):
        code = "".join(ch for ch in str(body.get("code") or "") if ch.isdigit())
        if ST["step"] != "code" or _st_expired():
            return JSONResponse({"ok": False, "error": "还没发码或已超时，请先点「发送验证码」"})
        if len(code) < 4:
            return JSONResponse({"ok": False, "error": "验证码格式不对（应为 4~6 位数字）"})

        async def job(mgr):
            cw = mgr.mtproto_client
            await cw.ensure_connected(timeout=15)
            try:
                await cw.client.sign_in(phone=ST["phone"], phone_code_hash=ST["hash"], code=code)
            except SessionPasswordNeededError:
                ST.update({"step": "pass", "ts": time.time()})
                logger.info("[WebLogin] 验证码通过，等页面填二级密码")
                return {"ok": True, "need_password": True, "msg": "验证码正确，这号开了两步验证，填二级密码完成登录"}
            except Exception as e:
                logger.error(f"[WebLogin] 签入失败: {_err_line(e)}")
                return {"ok": False, "error": _err(e)}
            try:
                await post_login_hook(mgr, cw.client)
            except Exception:
                pass
            me = None
            try:
                me = await asyncio.wait_for(cw.client.get_me(), timeout=READ_TIMEOUT)
            except Exception:
                pass
            _st_reset()
            logger.info(f"[WebLogin] 验证码登录成功 id={getattr(me, 'id', '?')}")
            return {"ok": True, "done": True, "user": _user_dict(me) if me else None,
                    "msg": "登录成功，会话已保存"}

        return JSONResponse(await _run(job))

    @app.post("/api/mtlogin/pass")
    async def api_pass(body: dict):
        pwd = str(body.get("password") or "").strip()
        if ST["step"] != "pass":
            return JSONResponse({"ok": False, "error": "当前不在二级密码步骤"})
        if not pwd:
            return JSONResponse({"ok": False, "error": "密码为空"})

        async def job(mgr):
            cw = mgr.mtproto_client
            await cw.ensure_connected(timeout=15)
            try:
                await cw.client.sign_in(password=pwd)
            except Exception as e:
                logger.error(f"[WebLogin] 二级密码失败: {_err_line(e)}")
                return {"ok": False, "error": _err(e)}
            try:
                await post_login_hook(mgr, cw.client)
            except Exception:
                pass
            me = None
            try:
                me = await asyncio.wait_for(cw.client.get_me(), timeout=READ_TIMEOUT)
            except Exception:
                pass
            _st_reset()
            logger.info(f"[WebLogin] 二级密码登录成功 id={getattr(me, 'id', '?')}")
            return {"ok": True, "done": True, "user": _user_dict(me) if me else None,
                    "msg": "登录成功，会话已保存"}

        return JSONResponse(await _run(job))

    # ===== 扫码 =====
    @app.post("/api/mtlogin/qr/start")
    async def api_qr_start():
        async def job(mgr):
            cw = mgr.mtproto_client
            if await cw.is_authorized():
                return {"ok": False, "error": "当前已登录；要换号先点右上角「退出登录 / 换号」"}
            # 已经扫码确认、正等二级密码：别再生成新码，否则这半步白费
            if QR.get("status") == "need_password":
                return {"ok": True, "status": "need_password", "url": None, "expires_in": 0}
            if not await cw.ensure_connected(timeout=15):
                return {"ok": False, "error": "MTProto 连接失败（检查代理/网络）"}
            # 已有一张还在有效期内（多个页面同时刷新时别再申请新 token）
            cur = QR.get("qr")
            if cur and QR.get("status") == "waiting":
                left = _qr_left(cur)
                if left > 8:
                    QR["poll_ts"] = time.time()
                    return {"ok": True, "status": "waiting", "url": cur.url, "expires_in": left}
            old = QR.get("task")
            if old and not old.done():
                old.cancel()
                try:
                    await asyncio.sleep(0.2)
                except Exception:
                    pass
            _st_reset()
            _qr_reset()
            try:
                qr = await cw.client.qr_login()
            except Exception as e:
                logger.error(f"[WebLogin] 生成二维码失败: {_err_line(e)}")
                return {"ok": False, "error": _err(e)}
            QR.update({"qr": qr, "status": "waiting", "err": None, "poll_ts": time.time()})
            QR["task"] = asyncio.create_task(_qr_worker(mgr, cw, qr))
            logger.info("[WebLogin] 已生成二维码（tg://login 深链）")
            return {"ok": True, "status": "waiting", "url": qr.url, "expires_in": _qr_left(qr)}

        return JSONResponse(await _run(job))

    @app.post("/api/mtlogin/qr/poll")
    async def api_qr_poll():
        QR["poll_ts"] = time.time()
        qr = QR.get("qr")
        return JSONResponse({
            "ok": True,
            "status": QR.get("status"),
            "err": QR.get("err"),
            "url": qr.url if qr else None,
            "expires_in": _qr_left(qr) if qr else 0,
            "user": QR.get("user"),
        })

    @app.post("/api/mtlogin/qr/pass")
    async def api_qr_pass(body: dict):
        pwd = str(body.get("password") or "").strip()
        if QR.get("status") != "need_password":
            return JSONResponse({"ok": False, "error": "当前不在二级密码步骤"})
        if not pwd:
            return JSONResponse({"ok": False, "error": "密码为空"})

        async def job(mgr):
            cw = mgr.mtproto_client
            await cw.ensure_connected(timeout=15)
            try:
                await cw.client.sign_in(password=pwd)
            except Exception as e:
                logger.error(f"[WebLogin] 扫码二级密码失败: {_err_line(e)}")
                return {"ok": False, "error": _err(e)}
            try:
                await post_login_hook(mgr, cw.client)
            except Exception:
                pass
            me = None
            try:
                me = await asyncio.wait_for(cw.client.get_me(), timeout=READ_TIMEOUT)
            except Exception:
                pass
            QR.update({"status": "done", "user": _user_dict(me) if me else None})
            logger.info(f"[WebLogin] 扫码+二级密码登录成功 id={getattr(me, 'id', '?')}")
            return {"ok": True, "done": True, "user": _user_dict(me) if me else None,
                    "msg": "登录成功，会话已保存"}

        return JSONResponse(await _run(job))

    @app.post("/api/mtlogin/qr/cancel")
    async def api_qr_cancel():
        async def job(mgr):
            t = QR.get("task")
            if t and not t.done():
                t.cancel()
            _qr_reset()
            return {"ok": True}

        return JSONResponse(await _run(job))

    # ===== 会话备份 =====
    @app.get("/api/mtlogin/session/export")
    async def api_session_export():
        mgr = get_manager()
        cw = getattr(mgr, "mtproto_client", None) if mgr else None
        p = _sess_path(cw)
        if not os.path.exists(p):
            return JSONResponse({"ok": False, "error": "还没有 session 文件（本账号从未登录成功过）"}, status_code=404)
        return FileResponse(p, filename="openbot.session", media_type="application/octet-stream")

    @app.post("/api/mtlogin/session/import")
    async def api_session_import(request: Request):
        data = await request.body()
        if not data or len(data) < 1024:
            return JSONResponse({"ok": False, "error": "文件为空或太小，不是有效 session"})
        if not data.startswith(b"SQLite format 3"):
            return JSONResponse({"ok": False, "error": "这不是 Telethon session 文件（应为 SQLite 格式）"})

        async def job(mgr):
            cw = mgr.mtproto_client
            p = _sess_path(cw)
            try:
                os.makedirs(os.path.dirname(p) or ".", exist_ok=True)
                if os.path.exists(p):
                    shutil.copy2(p, p + ".bak-" + time.strftime("%Y%m%d-%H%M%S"))
                tmp = p + ".tmp-import"
                with open(tmp, "wb") as f:
                    f.write(data)
                os.replace(tmp, p)
                logger.info(f"[WebLogin] 已导入 session {len(data)}B")
            except Exception as e:
                logger.error(f"[WebLogin] 写入 session 失败: {_err_line(e)}")
                return {"ok": False, "error": f"写入失败: {e}"}
            ok = await cw.reset_client(backup=False)
            auth = await cw.is_authorized() if ok else False
            if auth:
                try:
                    await post_login_hook(mgr, cw.client)
                except Exception:
                    pass
            logger.info(f"[WebLogin] 导入会话后 authorized={auth}")
            return {"ok": True, "authorized": auth,
                    "msg": "会话已导入" + ("，账号已恢复登录" if auth else "，但授权校验没通过（这份会话多半已失效）")}

        return JSONResponse(await _run(job))

    # ===== 退出登录 / 换号 =====
    @app.post("/api/mtlogin/logout")
    async def api_logout(body: dict):
        if not body.get("confirm"):
            return JSONResponse({"ok": False, "error": "需要确认（前端会先弹一次确认框）"})

        async def job(mgr):
            cw = mgr.mtproto_client
            t = QR.get("task")
            if t and not t.done():
                t.cancel()
            _qr_reset()
            _st_reset()
            p = _sess_path(cw)
            try:
                if os.path.exists(p):
                    bak = p + ".bak-" + time.strftime("%Y%m%d-%H%M%S")
                    shutil.copy2(p, bak)
                    logger.info(f"[WebLogin] 退出前已备份 session: {os.path.basename(bak)}")
            except Exception as e:
                logger.warning(f"[WebLogin] 备份 session 失败（继续）: {_err_line(e)}")

            revoked = False
            try:
                if await cw.is_authorized():
                    revoked = await cw.client.log_out()
                    logger.info(f"[WebLogin] 服务端已注销 log_out={revoked}")
            except Exception as e:
                logger.warning(f"[WebLogin] log_out 失败，改本地清理: {_err_line(e)}")
            if not revoked:
                try:
                    if cw.client and cw.client.is_connected():
                        await cw.client.disconnect()
                except Exception:
                    pass
                try:
                    if os.path.exists(p):
                        os.remove(p)
                except Exception as e:
                    logger.warning(f"[WebLogin] 删除 session 失败: {_err_line(e)}")

            ok = await cw.reset_client(backup=False)
            try:
                from core import download_engine as _engine
                _engine.SAVED_USER_ID = None
            except Exception:
                pass
            return {"ok": True, "connected": ok,
                    "msg": "已退出登录（旧会话已备份），现在可以登录另一个号了"}

        return JSONResponse(await _run(job))

    logger.info("✅ [WebLogin] 网页登录路由已注册：/mtlogin")


# ---- 配置热更新（保存后由 core.config_runtime 调用）----
def _refresh_from_env():
    """重算本模块的模块级常量（保存配置后由 core.config_runtime 调用）"""
    global QR_IDLE_STOP
    QR_IDLE_STOP = float(os.getenv("QR_IDLE_STOP", "90"))

try:
    from core.config_runtime import register_refresher as _reg_cfg_rt
    _reg_cfg_rt(_refresh_from_env)
except Exception:  # pragma: no cover
    pass
