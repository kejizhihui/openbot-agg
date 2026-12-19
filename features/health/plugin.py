# -*- coding: utf-8 -*-
"""
正式插件 health —— /health 项目体检（只读，不删任何文件）
[2026-12-14] 从 tmp_plugins/health 迁入 features/，随镜像发布，不再依赖数据侧挂载目录
显示顺序：运行 → 设备与网络 → 插件 → 空间 → 数据库 → 数据 → 垃圾
每条异常都附「→ 处理」建议（可直接复制的命令）
纯规则实现，不调 AI、不耗 token
"""

import os
import glob
import json
import time
import shutil
import asyncio
import datetime
import subprocess

__MODULE_NAME__ = "项目体检"

APP = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

ISSUES = []          # [(标题, 处理建议)]


def _size(path):
    total, n = 0, 0
    for root, dirs, files in os.walk(path):
        for f in files:
            n += 1
            if n > 30000:
                return total, n
            try:
                total += os.path.getsize(os.path.join(root, f))
            except OSError:
                pass
    return total, n


def _h(n):
    if n >= 1024 ** 3:
        return "%.1fGB" % (n / 1024 ** 3)
    if n >= 1024 ** 2:
        return "%.0fMB" % (n / 1024 ** 2)
    if n >= 1024:
        return "%.0fKB" % (n / 1024)
    return "%dB" % n


def _issue(title, advice):
    ISSUES.append((title, advice))


def _meminfo():
    """返回 (总内存, 可用内存) 字节。
    [2026-12-07] 优先走 core.health_probe.probe_mem（与 self_check 共用读数）；
    老内核没有 MemAvailable，用 Free+Buffers+Cached 兜底（core 里已含该兜底，这里留本地实现做兼容）"""
    try:
        from core.health_probe import probe_mem
        r = probe_mem()
        if r.get("ok"):
            return r["total"], r["available"]
    except Exception:
        pass
    kv = {}
    try:
        with open("/proc/meminfo") as f:
            for line in f:
                parts = line.split()
                if len(parts) >= 2 and parts[0].endswith(":"):
                    try:
                        kv[parts[0].rstrip(":")] = int(parts[1]) * 1024
                    except ValueError:
                        pass
    except Exception:
        return 0, 0
    total = kv.get("MemTotal", 0)
    avail = kv.get("MemAvailable", 0)
    if not avail:
        avail = kv.get("MemFree", 0) + kv.get("Buffers", 0) + kv.get("Cached", 0)
    return total, avail


# ---------- 1 运行 ----------
def check_runtime(out):
    import sys
    rss = 0
    try:
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    rss = int(line.split()[1]) * 1024
                    break
    except Exception:
        pass
    up = 0
    try:
        up = (time.time() - os.stat("/proc/1").st_ctime) / 3600
    except Exception:
        pass

    if up >= 24:
        uptxt = "%.1f 天" % (up / 24)
    else:
        uptxt = "%.1f 小时" % up
    out.append("已跑 %s｜RSS %s｜Python %s" % (uptxt, _h(rss), sys.version.split()[0]))
    if 0 < up < 0.2:
        out.append("提示：刚重启不久，部分计数偏低属正常")
    if rss > 800 * 1024 ** 2:
        _issue("进程内存 %s，接近上限" % _h(rss),
               "重启释放：docker restart openbot-bot；若反复涨，查泄漏")


# ---------- 2 设备与网络 ----------
def check_sys(out):
    cpu = os.cpu_count() or 0
    load = ""
    try:
        l1, l5, l15 = os.getloadavg()
        load = "｜负载 %.2f" % l1
    except Exception:
        pass
    mt, ma = _meminfo()
    mem = ""
    if mt:
        mem = "｜内存 %s/%s" % (_h(mt - ma), _h(mt))
    out.append("CPU %d 核%s%s" % (cpu, load, mem))

    # [2026-12-07] 磁盘读数优先走 core.health_probe（与 self_check 共用；阈值仍留在本插件）
    _d = None
    try:
        from core.health_probe import probe_disk
        _d = probe_disk(APP)
    except Exception:
        _d = None
    if _d and _d.get("ok"):
        t, u, f = _d["total"], _d["used"], _d["free"]
    else:
        t, u, f = shutil.disk_usage(APP)
    pct = f * 100.0 / t                                   # 剩余比例（报警阈值用它）
    _upct = (u * 100.0 / (u + f)) if (u + f) else 0.0      # 已用比例，[2026-12-07] 统一为 df 口径 used/(used+free)
    out.append("磁盘 剩余 %s / %s（已用 %.0f%%，剩余 %.0f%%）" % (_h(f), _h(t), _upct, pct))
    if f < 2 * 1024 ** 3 or pct < 15:
        _issue("磁盘只剩 %s（%.0f%%）" % (_h(f), pct),
               "看谁占的：docker exec openbot-bot du -sh /app/download /app/logs /app/data | sort -h")
    if mt and ma and ma < 200 * 1024 ** 2:
        _issue("可用内存只剩 %s" % _h(ma),
               "看谁吃的：docker stats --no-stream；必要时 docker restart openbot-bot")

    def probe(args):
        try:
            r = subprocess.run(args, capture_output=True, text=True, timeout=9)
            return (r.stdout or r.stderr).strip()[:80]
        except Exception as e:
            return "err:%s" % e

    p = probe(["curl", "-s", "-o", "/dev/null", "-m", "6", "-w", "%{http_code} %{time_total}s",
               "-x", "http://openbot-clash:7897", "https://api.telegram.org/"])
    d = probe(["curl", "-s", "-o", "/dev/null", "-m", "2", "-w", "%{http_code} %{time_total}s",
               "--noproxy", "*", "https://api.telegram.org/"])
    out.append("出站 代理 %s ｜ 直连 %s（直连 000 正常）" % (p, d))
    code = p.split(" ")[0] if p else ""
    if not code.isdigit() or code == "000" or int(code) >= 500:
        _issue("走代理到 Telegram 不通（%s）" % p,
               "看代理容器：docker ps | grep clash；必要时 docker restart openbot-clash")
    else:
        try:
            sec = float(p.split(" ")[1].rstrip("s"))
            if sec > 3:
                _issue("代理延迟 %.1fs，偏高" % sec,
                       "看代理负载：docker logs --tail 30 openbot-clash")
        except Exception:
            pass


# ---------- 3 插件 ----------
def check_plugins(out):
    from core.plugin_scanner import LAST_RESULTS, outcome_of
    from core.command_registry import get_plugin_map

    enabled = []
    cfgp = os.path.join(APP, "tmp_plugins", "config.json")
    if os.path.isfile(cfgp):
        try:
            with open(cfgp, "r", encoding="utf-8") as f:
                enabled = json.load(f).get("enabled_plugins", []) or []
        except Exception as e:
            _issue("config.json 读不出来", "检查格式：docker exec openbot-bot cat /app/tmp_plugins/config.json（%s）" % e)

    ok = set()
    for r in (LAST_RESULTS or []):
        name = str(r.get("name", ""))
        if name.startswith("tmp/"):
            name = name[4:]
        # [FIX-20261214-ST1] 成败改走 outcome_of()（原来只认 status 前缀 ✅）
        if outcome_of(r) == "success":
            ok.add(name)

    bad = [n for n in enabled if n not in ok]
    pm = get_plugin_map() or {}
    cmds = set()
    for k, v in pm.items():
        if isinstance(v, dict):
            cmds |= set(v.get("cmds") or [])
    out.append("临时插件 %d/%d 成功｜注册命令 %d 条｜插件条目 %d 个"
               % (len(enabled) - len(bad), len(enabled), len(cmds), len(pm)))

    tags = []
    for n in enabled:
        tags.append("%s %s" % (n, "✅" if n in ok else "❌"))
    if tags:
        out.append("｜".join(tags))

    for n in bad:
        _issue("插件 %s 启用但没加载成功" % n,
               "看原因：docker logs --tail 80 openbot-bot 2>&1 | grep -A2 '%s'" % n)

    for n in enabled:
        hp = os.path.join(APP, "tmp_plugins", n, "help.txt")
        if not os.path.isfile(hp):
            _issue("插件 %s 没有 help.txt，菜单里看不到" % n,
                   "补一行：echo '/命令 - 说明' > /app/tmp_plugins/%s/help.txt 再重启" % n)
            continue
        try:
            with open(hp, "r", encoding="utf-8") as f:
                text = f.read()
        except Exception:
            continue
        declared = set()
        for line in text.splitlines():
            line = line.strip()
            if line.startswith("/") and " - " in line:
                # [2026-12-08] help.txt 里可能带参数占位（/health [路径]），只取命令名本体再比对
                declared.add(line.split(" - ")[0].strip().split(" ")[0])
        missing = declared - cmds
        if missing:
            _issue("%s 的 help.txt 有未注册命令：%s" % (n, "、".join(sorted(missing))),
                   "在 plugin.py 里注册它，或从 help.txt 删掉这行，然后 docker restart openbot-bot")

    for d in glob.glob(os.path.join(APP, "tmp_plugins", "*")):
        if os.path.isdir(d):
            nm = os.path.basename(d)
            if nm not in enabled and nm != "__pycache__":
                _issue("插件目录 %s 存在但没启用" % nm,
                       "要启用就把 \"%s\" 加进 /app/tmp_plugins/config.json 的 enabled_plugins，再重启；不要就删掉" % nm)


# ---------- 4 空间 ----------
def check_space(out):
    rows = []
    for name in ("download", "data", "logs", "sessions", "ai_memory", "feed_box", "tmp_plugins"):
        p = os.path.join(APP, name)
        if os.path.isdir(p):
            s, n = _size(p)
            rows.append((s, n, name))
    rows.sort(reverse=True)
    out.append("｜".join("%s %s" % (r[2], _h(r[0])) for r in rows) or "（没有挂载目录）")

    dl = os.path.join(APP, "download")
    if os.path.isdir(dl):
        sub = []
        for d in glob.glob(os.path.join(dl, "*"))[:60]:
            if os.path.isdir(d):
                ss, _ = _size(d)
                sub.append((ss, os.path.basename(d)))
        sub.sort(reverse=True)
        for ss, nm in sub[:3]:
            if ss > 0:
                out.append("download/%s %s" % (nm, _h(ss)))

    tp = os.path.join(APP, "tmp_plugins")
    plug = []
    for d in glob.glob(os.path.join(tp, "*")):
        nm = os.path.basename(d)
        if os.path.isdir(d) and nm != "__pycache__":
            ss, _ = _size(d)
            plug.append((ss, nm))
    plug.sort(reverse=True)
    if plug:
        out.append("插件占用 " + "｜".join("%s %s" % (nm, _h(ss)) for ss, nm in plug))

    for s, n, name in rows:
        if s > 8 * 1024 ** 3:
            _issue("%s 目录 %s，偏大" % (name, _h(s)),
                   "docker exec openbot-bot du -sh /app/%s/* | sort -h | tail -5" % name)


# ---------- 5 数据库 ----------
def check_db(out):
    import sqlite3
    items = []
    for base in (os.path.join(APP, "data"), os.path.join(APP, "download")):
        for f in glob.glob(os.path.join(base, "*.db")):
            try:
                items.append((os.path.getsize(f), f))
            except OSError:
                pass
    items.sort(reverse=True)
    out.append("%d 个，合计 %s" % (len(items), _h(sum(s for s, _ in items))))
    line = []
    for s, f in items[:4]:
        wal = f + "-wal"
        w = os.path.getsize(wal) if os.path.exists(wal) else 0
        line.append("%s %s%s" % (os.path.basename(f), _h(s), "(wal %s)" % _h(w) if w else ""))
        if w > 100 * 1024 ** 2:
            _issue("%s 的 WAL 已 %s" % (os.path.basename(f), _h(w)),
                   "重启触发 checkpoint：docker restart openbot-bot")
    if line:
        out.append("｜".join(line))

    bad = []
    for s, f in items:
        if s > 20 * 1024 ** 2:
            continue
        try:
            conn = sqlite3.connect("file:%s?mode=ro" % f, uri=True)
            r = conn.execute("PRAGMA quick_check(1)").fetchone()
            conn.close()
            if r and r[0] != "ok":
                bad.append("%s(%s)" % (os.path.basename(f), r[0]))
        except Exception as e:
            bad.append("%s(%s)" % (os.path.basename(f), e))
    if bad:
        _issue("数据库完整性异常：" + "、".join(bad[:3]),
               "先备份再修：docker exec openbot-bot cp /app/download/xxx.db /app/download/xxx.db.bak")


# ---------- 6 数据 ----------
def check_data(out):
    fb = os.path.join(APP, "feed_box")
    n_fb = sum(len(fs) for _, _, fs in os.walk(fb)) if os.path.isdir(fb) else 0
    out.append("投喂箱 %d 个文件" % n_fb)

    dl = os.path.join(APP, "download")
    old, old_size = 0, 0
    limit = time.time() - 7 * 86400
    if os.path.isdir(dl):
        for root, dirs, files in os.walk(dl):
            for f in files:
                p = os.path.join(root, f)
                try:
                    st = os.stat(p)
                    if st.st_mtime < limit:
                        old += 1
                        old_size += st.st_size
                except OSError:
                    pass
    out.append("下载目录 7 天未动 %d 个 %s" % (old, _h(old_size)))
    if old > 50:
        _issue("download 里 7 天没动的文件 %d 个（%s）" % (old, _h(old_size)),
               "先看清单：docker exec openbot-bot sh -c 'find /app/download -type f -mtime +7 | head -30'")

    ss = glob.glob(os.path.join(APP, "sessions", "*.session"))
    if ss:
        big = max(ss, key=os.path.getsize)
        out.append("会话文件 %d 个，最大 %s %s" % (len(ss), os.path.basename(big), _h(os.path.getsize(big))))


# ---------- 7 垃圾 ----------
def check_junk(out):
    junk = []
    for pat in ("_*.py", "*.bak", "*.bak-*", "*.tar", "*.tar.gz", "*.tmp"):
        junk += glob.glob(os.path.join(APP, pat))
    junk = [j for j in junk if os.path.isfile(j)]
    if not junk:
        out.append("无")
        return
    total = sum(os.path.getsize(j) for j in junk)
    out.append("%d 个，%s" % (len(junk), _h(total)))
    for j in junk[:4]:
        out.append("%s %s" % (os.path.basename(j), _h(os.path.getsize(j))))
    _issue("根目录有 %d 个调试/备份文件（%s）" % (len(junk), _h(total)),
           "确认没用后删：docker exec openbot-bot rm -f /app/%s" % os.path.basename(junk[0]))


BLOCKS = [
    ("运行", check_runtime),
    ("设备与网络", check_sys),
    ("插件", check_plugins),
    ("空间", check_space),
    ("数据库", check_db),
    ("数据", check_data),
    ("垃圾", check_junk),
]


async def _disk_only(update, raw):
    """[2026-12-08] /health <路径>：只报该目录所在磁盘（承接原 /status 的路径参数）

    路径限制在 /app 内，防管理员探测宿主机任意磁盘。
    """
    base = APP if not raw or raw == "." else os.path.abspath(os.path.join(APP, raw))
    if not (base == APP or base.startswith(APP + os.sep)):
        return await update.message.reply_text(
            "❌ 路径必须在 /app 内，例如 /health /app/download"
        )
    if not os.path.exists(base):
        return await update.message.reply_text(
            "❌ 目录不存在：%s\n可用的挂载目录：download、data、logs、sessions、tmp_plugins、feed_box、ai_memory" % base
        )

    _d = None
    try:
        from core.health_probe import probe_disk
        _d = probe_disk(base)
    except Exception:
        _d = None
    if _d and _d.get("ok"):
        t, u, f = _d["total"], _d["used"], _d["free"]
        shown = _d.get("path", base)
    else:
        try:
            t, u, f = shutil.disk_usage(base)
            shown = base
        except Exception as e:
            return await update.message.reply_text("❌ 读不到磁盘：%s\n（%s）" % (base, e))

    pct = f * 100.0 / t if t else 0.0
    _upct = (u * 100.0 / (u + f)) if (u + f) else 0.0
    text = ("🩺 磁盘检查 " + base + "\n"
            "━━━━━━━━━━━━━━━\n"
            "路径 " + shown + "\n"
            "剩余 %s / %s（已用 %.0f%%，剩余 %.0f%%）" % (_h(f), _h(t), _upct, pct))
    if f < 2 * 1024 ** 3 or pct < 15:
        text += "\n⚠️ 低于告警线（<2GB 或 <15%）"
    else:
        text += "\n✅ 高于告警线（≥2GB 且 ≥15%）"
    await update.message.reply_text(text)


# [FIX-20261209-B5] ISSUES 是模块级共享列表，而 bot 开了 concurrent_updates：
#   两个 /health 同时跑会互相 clear()、串结果。这里加互斥锁，第二个直接劝退。
_HEALTH_LOCK = None


async def cmd_health(update, context):
    global _HEALTH_LOCK
    if _HEALTH_LOCK is None:
        import asyncio as _aio
        _HEALTH_LOCK = _aio.Lock()
    if _HEALTH_LOCK.locked():
        await update.message.reply_text("⏳ 另一个 /health 正在执行，等它跑完再发（避免结果互相覆盖）")
        return
    async with _HEALTH_LOCK:
        await _health_impl(update, context)


async def _health_impl(update, context):
    ISSUES.clear()
    args = [a for a in (getattr(context, "args", None) or []) if a.strip()]
    if args:
        return await _disk_only(update, args[0])
    blocks = []
    t0 = time.time()
    slow = []
    for name, fn in BLOCKS:
        t = time.time()
        lines = []
        try:
            # [FIX-20261202-R9] 这些检查全是阻塞调用（subprocess 最长 9s、os.walk 上万文件、
            #   sqlite 查询），原来直接在 async handler 里跑 → 体检期间整个 bot 事件循环被占死
            #   （命令不回、轮询停摆）。改到线程池执行，await 期间事件循环照常转。
            await asyncio.get_running_loop().run_in_executor(None, fn, lines)
        except Exception as e:
            lines.append("⚠️ 检查异常: %s" % e)
        cost = time.time() - t
        if cost > 1.0:
            slow.append("%s %.1fs" % (name, cost))
        blocks.append((name, lines))
    used = time.time() - t0

    head = ["🩺 项目体检 " + datetime.datetime.now().strftime("%m-%d %H:%M") + "（%.1fs）" % used]
    if ISSUES:
        head.append("⚠️ %d 项需处理" % len(ISSUES))
        for i, (title, advice) in enumerate(ISSUES[:6], 1):
            head.append("%d. %s" % (i, title))
            head.append("   → " + advice.strip())
        if len(ISSUES) > 6:
            head.append("…… 另有 %d 项，见明细" % (len(ISSUES) - 6))
    else:
        head.append("✅ 未发现异常")

    body = []
    for i, (name, lines) in enumerate(blocks, 1):
        body.append("")
        body.append("【%d %s】" % (i, name))
        for ln in lines:
            body.append("  " + ln)
    if slow:
        body.append("")
        body.append("（慢项：%s）" % "、".join(slow))

    text = "\n".join(head + body)
    if len(text) > 3800:
        text = text[:3760] + "\n…（已截断）"
    await update.message.reply_text(text)


def register(manager):
    from core.command_registry import register_handler
    from telegram.ext import CommandHandler
    register_handler(CommandHandler("health", cmd_health), __name__)
