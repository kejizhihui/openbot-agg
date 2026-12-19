#openboteatures	unnel\plugin.py
import re
import os
import logging
import asyncio
import html  # [FIX-20261024-E-06] html.escape 防 XSS
import urllib.request
import urllib.error
import json
from telegram import Update
from telegram.ext import ContextTypes, CommandHandler
from core.command_registry import register_handler
from core.utils import is_admin

logger = logging.getLogger(__name__)

__MODULE_NAME__ = "隧道地址"

def _no_proxy_opener():
    # 绕过系统 http_proxy（容器内 proxy 指向 clash，连内网 openbot-tunnel 会被代理劫持导致 Connection refused）
    return urllib.request.build_opener(urllib.request.ProxyHandler({}))

# [FIX-20261115-B174] 门禁防呆：1314 口令不对时不会报错，而是直接吐「OpenBot 访问口令」登录页 HTML，
# 旧代码把整段 HTML 当地址贴进消息。/clweb 出现过这个问题，故在底层判定并把 HTML 当失败抛出。
class GateBlocked(Exception):
    """目标返回了 HTML 登录页（被访问口令门禁挡住），不是真实数据。"""

def _looks_html(s):
    head = (s or "")[:300].lstrip().lower()
    return head.startswith("<!doctype") or head.startswith("<html") or "<title>openbot 访问口令" in head

_AUTH_TOKEN = ""  # [FIX-20261025-AUTH2] 缓存口令；从 manager.config(.env) 读，不依赖容器 env
def _auth_headers():
    # 1314 隧道控制台已加口令保护，/clweb 读取地址/状态时带上 Bearer 口令
    t = _AUTH_TOKEN or os.environ.get("WEB_AUTH_TOKEN", "").strip()
    return {"Authorization": "Bearer " + t} if t else {}

async def async_url_get(url, timeout=5):
    opener = _no_proxy_opener()
    def _do():
        req = urllib.request.Request(url, headers=_auth_headers())
        body = opener.open(req, timeout=timeout).read().decode("utf-8", "replace").strip()
        if _looks_html(body):  # [FIX-20261115-B174] 登录页 HTML 一律视为被门禁挡，绝不当成地址
            raise GateBlocked("被访问口令门禁挡住（返回登录页 HTML）")
        return body
    return await asyncio.get_event_loop().run_in_executor(None, _do)

async def async_url_status(url, timeout=8):
    """探测公网地址可访问性：返回HTTP状态码；<400视为可访问（200/302等）；异常或不可达返回None"""
    opener = _no_proxy_opener()
    def _do():
        try:
            req = urllib.request.Request(url, headers=_auth_headers())
            resp = opener.open(req, timeout=timeout)
            return resp.status
        except urllib.error.HTTPError as e:
            return e.code  # 530/502 等 => 隧道未就绪，仍不可访问
        except Exception:
            return None
    return await asyncio.get_event_loop().run_in_executor(None, _do)

async def handle_clweb(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/clweb [cz] - 查看公网Web状态，cz重启换域名"""
    manager = getattr(handle_clweb, "manager", None) or context.bot_data.get('manager')
    if not manager or not is_admin(update.effective_user.id, manager.config): return
    # [FIX-20261025-AUTH2] 从 manager.config(.env) 读口令注入 Bearer，bot 容器 env 无 WEB_AUTH_TOKEN
    global _AUTH_TOKEN
    _AUTH_TOKEN = (manager.config.get("WEB_AUTH_TOKEN") or "").strip() if manager.config else ""

    # 隧道控制口 / 状态口地址：从 .env 读（端口映射或单独 run 变了只需改 .env，不用动代码）
    TUNNEL_API = os.environ.get("TUNNEL_API_URL", "http://openbot-tunnel:1314")
    TUNNEL_METRICS = os.environ.get("TUNNEL_METRICS_URL", "http://openbot-tunnel:20241/metrics")

    try:
        old_url = await asyncio.wait_for(async_url_get(TUNNEL_API, timeout=5), timeout=10)
        new_url = None
        tail_note = ""
        if context.args and context.args[0] == "cz":
            # [FIX-20261202-CZ1] 限流期不给重开：每次 cz 都是一次全新的 quick tunnel 申请，
            # 退避期里再撞一次只会把 60s→180s→600s→1800s 越拖越深，还可能把活着的隧道打没。
            pre_state = ""
            try:
                st0 = await asyncio.wait_for(async_url_get(TUNNEL_API + "/status", timeout=4), timeout=6)
                pre_state = (json.loads(st0).get('state') or "").strip()
            except Exception:
                pass
            if pre_state == "rate_limited":
                await update.effective_message.reply_text(
                    "⛔ 现在是 Cloudflare 限流退避期，cz 会再申请一次、把退避拖得更久，这次不重开。\n"
                    "隧道端会自动按 1 / 3 / 10 / 30 分钟重试，恢复后直接发 /clweb 就有新地址。\n"
                    "局域网导航页：http://192.168.1.212:7777/（首页可进所有页面）",
                )
                return

            # [FIX-20261202-CZ2] 文案按实测改：http2 下通常 20 秒出域名，不是"约3分钟"
            await update.effective_message.reply_text(
                "🔄 正在重启隧道、换新域名（通常 20~60 秒，被限流时更久）…",
            )
            restart_ok = True
            try:
                await asyncio.wait_for(async_url_get(TUNNEL_API + "/restart", timeout=3), timeout=5)
            except Exception as e:  # [FIX-20261202-CZ3] 请求没发出去要让它可见，不再静默吞掉
                restart_ok = False
                logger.warning(f"[clweb cz] /restart 调用失败: {e}")

            # [FIX-20261202-CZ4] 轮询改读 /status（一次拿 state+url）：
            #   旧逻辑拿公网 curl <400 当成功判据，quick tunnel 刚分配常 530/502 → 白等满 180 秒；
            #   且被限流时要等满 3 分钟才告知。现在限流立即打断，拿到新地址就走。
            for _ in range(16):  # 16 × 5s = 80s 上限（实测 20 秒内出地址）
                await asyncio.sleep(5)
                try:
                    st = await asyncio.wait_for(async_url_get(TUNNEL_API + "/status", timeout=3), timeout=5)
                    d = json.loads(st)
                    s = (d.get('state') or "").strip()
                    u = (d.get('url') or "").strip()
                    if s == "rate_limited":
                        await update.effective_message.reply_text(
                            "⚠️ 重启后被 Cloudflare 限流（429），这次没换到新域名。\n"
                            "隧道端会按退避自动重试，恢复后发 /clweb 就有新地址；现在先用局域网导航页：http://192.168.1.212:7777/",
                        )
                        return
                    if u and u != old_url:
                        new_url = u
                        break
                except Exception:
                    continue

            if not restart_ok:
                tail_note = "⚠️ 重启请求没发出去（隧道接口无响应），地址可能没变。\n\n"
            elif new_url:
                # 轻量确认：最多 3 次、每次间隔 4 秒，不做长阻塞
                reach = None
                for _ in range(3):
                    reach = await asyncio.wait_for(async_url_status(new_url, timeout=5), timeout=8)
                    if reach is not None and reach < 400:
                        break
                    await asyncio.sleep(4)
                if reach is not None and reach < 400:
                    tail_note = "✅ 新域名已可公网访问。\n\n"
                else:
                    tail_note = "⏳ 新域名已分配，公网生效通常还要 10~20 秒。\n\n"
            else:
                tail_note = "⏱ 80 秒内没拿到新域名，隧道可能起得慢，稍后再发 /clweb 看看。\n\n"

        # 拿最新地址 + 目标列表（分线盒：一个公网地址按路径访问多个服务）
        url = new_url or ""
        targets = []
        state, reason = "", ""
        try:
            st = await asyncio.wait_for(async_url_get(TUNNEL_API + "/status", timeout=4), timeout=6)
            data = json.loads(st)
            url = data.get('url') or url
            targets = data.get('targets') or []
            # [FIX-20261201-CF4] 隧道端带上 state/reason，用来区分"启动中"和"已经死了/被限流"
            state = (data.get('state') or "").strip()
            reason = (data.get('reason') or "").strip()
        except Exception:
            pass
        if not url:
            # [FIX-20261201-CF4] 旧逻辑只会说"还在启动中，等10秒"，隧道真挂了也等不到地址
            if state == "rate_limited" or "429" in reason:
                await update.effective_message.reply_text(
                    "⚠️ 隧道被 Cloudflare 限流（429）\n"
                    "免费 quick tunnel 短时间申请太多，被拒了。这**不是**启动中，等 10 秒没用。\n"
                    "隧道端已加守护：按 1 / 3 / 10 / 30 分钟自动退避重试，恢复后直接发 /clweb 就有新地址。\n"
                    f"局域网导航页：http://192.168.1.212:7777/（首页可进所有页面）",
                )
            elif state == "down":
                await update.effective_message.reply_text(
                    "❌ 隧道进程已挂，不是启动中。\n"
                    + ("原因：" + reason + "\n" if reason else "")
                    + "发 /clweb cz 会重新拉起一次；被限流的话要等退避重试。",
                )
            else:
                await update.effective_message.reply_text(
                    "⚠️ 隧道还在启动中（cloudflared 已起，等待分配地址），10 秒后再发 /clweb 试试！",
                )
            return

        # 从20241拿状态
        metrics_status = "❌ 离线"
        active_conns = "0"
        total_requests = "0"
        try:
            metrics = await asyncio.wait_for(async_url_get(TUNNEL_METRICS, timeout=3), timeout=5)
            ha_conns = re.search(r'cloudflared_tunnel_ha_connections\s+(\d+)', metrics)
            concurrent = re.search(r'cloudflared_tunnel_concurrent_requests_per_tunnel\s+(\d+)', metrics)
            total_requests = (re.search(r'cloudflared_tunnel_total_requests\s+(\d+)', metrics)
                              or re.search(r'cloudflared_proxy_requests_total\s+(\d+)', metrics))  # [FIX-20261115-B174] 新版 cloudflared(2026.x) 已无 proxy_requests_total，改用 tunnel_total_requests
            if ha_conns and int(ha_conns.group(1)) > 0:
                metrics_status = "✅ 在线"
            active_conns = concurrent.group(1) if concurrent else "0"
            total_requests = total_requests.group(1) if total_requests else "0"
        except Exception as e:
            logger.warning(f"读metrics失败: {e}")
        
        # [FIX-20261024-E-06] 隧道 URL html.escape 防 XSS
        msg = tail_note + "🌐 <b>公网Web地址：</b>\n" + html.escape(url) + "\n\n📍 <b>访问入口（点击直达）：</b>\n"
        desc = {
            # [2026-12-08] 2.04 起根路径是导航页，所有页面一页看全；入口清单补「导航首页 + 代码两页」
            "/7777": ("🤖 bot 管理", "7777", [("/", "🏠 导航首页"), ("/qwjcxsm", "群文件查询"), ("/xzrw", "下载任务"), ("/tgzf", "推广转发"), ("/ztzf", "自动推广转发"), ("/qungl", "群管理"), ("/admin", "权限管理"), ("/cmds", "命令手册"), ("/cmds/code", "代码结构"), ("/cmds/code2", "代码明细")]),
            "/8888": ("🛡️ clash 订阅", "8888", [("", "订阅管理页")]),
            "/9091": ("📊 clash 面板", "9091", [("/ui", "可视化面板")]),
            "/11314": ("🌐 隧道控制台", "1314", [("/ui", "隧道控制台")]),
        }
        for t in targets:
            p = t.get('prefix', '')
            info = desc.get(p)
            if not info:
                continue
            name, port, pages = info
            msg += "\n<b>" + name + "</b>（端口 " + port + "）\n"
            for page, label in pages:
                full = p + (page if page.startswith("/") else ("/" + page if page else ""))
                link = url.rstrip('/') + full
                # [FIX-20261024-E-06] link html.escape
                msg += "　• <a href=\"" + html.escape(link, quote=True) + "\">" + html.escape(label) + "</a>\n"
        msg += "\n📊 <b>隧道状态：</b>" + metrics_status + "\n"
        msg += "🔌 当前并发请求：" + active_conns + "\n"
        msg += "📈 累计请求数：" + total_requests
        await update.effective_message.reply_text(msg, parse_mode="HTML")
    except GateBlocked:  # [FIX-20261115-B174] 口令不匹配时给出可读原因，而不是把 HTML 贴出来
        await update.effective_message.reply_text(
            "⚠️ 隧道控制台拒绝了口令（返回的是登录页，不是地址）\n"
            "说明隧道容器里的 TUNNEL_WEB_TOKEN 和 bot .env 的 WEB_AUTH_TOKEN 不是同一把钥匙。\n"
            "修法：重建隧道容器，env 里 TUNNEL_WEB_TOKEN 取 OpenBot-account2\\.env 的 WEB_AUTH_TOKEN。",
        )
    except Exception as e:
        await update.effective_message.reply_text(f"❌ 操作失败: {e}")

def register(manager):
    setattr(handle_clweb, "manager", manager)
    register_handler(CommandHandler("clweb", handle_clweb), __name__)
    logger.info(f"✅ [{__MODULE_NAME__}] 隧道地址插件已就绪")

