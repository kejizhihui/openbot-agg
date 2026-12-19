#openbot\core\proxy_manager.py
"""
【core 内置代理管理器】自动拉起 mihomo，实现"解压即用"，不依赖外部 Clash Verge。

设计：
  - .env 配了 SUB_URL  → 拉订阅→生成 mihomo 配置→拉起 bin/mihomo(操作系统自动选)
  - .env 没配 SUB_URL  → 跳过，直接连 Telegram（部署在国外/直连环境）
  - 端口固定 7897（和 .env 的 PROXY=http://127.0.0.1:7897 对应）
  - 自愈：订阅拉取失败重试3次；mihomo 进程挂了自动重启；节点测间隔 60 秒
"""
import logging
import os
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request

logger = logging.getLogger(__name__)

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BIN_DIR = os.path.join(BASE_DIR, "bin")
CONFIG_DIR = os.path.join(BASE_DIR, "config", "clash")
CONFIG_FILE = os.path.join(CONFIG_DIR, "config.yaml")
PROXY_PORT = 7897

_proc = None  # mihomo 子进程
_watch_thread = None
_watch_stop = threading.Event()
_sub_url = ""  # 记住订阅地址，看护时重拉


def _pick_binary() -> str:
    """根据操作系统和 CPU 架构自动选 mihomo 二进制"""
    import platform
    if sys.platform == "win32":
        candidates = [os.path.join(BIN_DIR, "mihomo.exe")]
    else:
        # Linux：根据 CPU 架构选
        arch = platform.machine().lower()
        if arch in ("aarch64", "arm64"):
            candidates = [
                os.path.join(BIN_DIR, "mihomo-arm64"),
                os.path.join(BIN_DIR, "mihomo-linux"),
            ]
        else:
            # x86_64 / amd64
            candidates = [
                os.path.join(BIN_DIR, "mihomo-linux"),
                os.path.join(BIN_DIR, "mihomo-arm64"),
            ]
    for p in candidates:
        if os.path.exists(p):
            return p
    raise FileNotFoundError(f"mihomo 二进制不存在，查找过: {candidates}")


def _fetch_subscription(sub_url: str, retries: int = 3) -> str:
    """拉订阅，失败自动重试"""
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            req = urllib.request.Request(
                sub_url,
                headers={"User-Agent": "clash-verge/v1.7.0"},
            )
            with urllib.request.urlopen(req, timeout=15) as resp:
                return resp.read().decode("utf-8", errors="replace")
        except Exception as e:
            last_err = e
            logger.warning(f"⚠️ 订阅拉取失败（第 {attempt}/{retries} 次）: {e}")
            if attempt < retries:
                time.sleep(10)
    raise last_err


def _patch_config(raw: str) -> str:
    """对 Clash YAML 做必要修改：改端口、关 external-controller、缩短测间隔"""
    out = []
    for line in raw.splitlines():
        s = line.strip()
        if s.startswith("mixed-port:"):
            out.append(f"mixed-port: {PROXY_PORT}")
        elif s.startswith("external-controller:"):
            continue  # 不开外部控制
        elif s.startswith("interval:"):
            # 把所有 url-test/fallback 的 interval 改成 60 秒（更快发现挂节点）
            out.append("interval: 60")
        else:
            out.append(line)
    return "\n".join(out) + "\n"


def _wait_proxy_ready(timeout: int = 30) -> bool:
    """等 7897 端口能通"""
    import socket
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            s = socket.create_connection(("127.0.0.1", PROXY_PORT), timeout=2)
            s.close()
            return True
        except OSError:
            time.sleep(1)
    return False


def _launch_mihomo() -> bool:
    """拉起 mihomo 进程"""
    global _proc
    try:
        binary = _pick_binary()
        log_path = os.path.join(BASE_DIR, "logs", "mihomo.log")
        os.makedirs(os.path.dirname(log_path), exist_ok=True)
        log_fh = open(log_path, "ab")
        _proc = subprocess.Popen(
            [binary, "-f", CONFIG_FILE, "-d", CONFIG_DIR],
            stdout=log_fh, stderr=subprocess.STDOUT,
        )
        # [FIX-20261024-B-07] 父进程关闭自己的句柄副本（子进程已继承），避免重启 N 次累积 N 个句柄
        try:
            log_fh.close()
        except Exception:
            pass
        return _wait_proxy_ready(timeout=30)
    except Exception as e:
        logger.error(f"❌ mihomo 拉起失败: {e}")
        return False


def _watch_loop():
    """看护线程：mihomo 挂了自动重启，每 10 秒检查"""
    global _proc
    while not _watch_stop.wait(10):
        if _proc and _proc.poll() is None:
            continue  # 活着
        # 挂了
        logger.warning("⚠️ mihomo 进程已退出，10 秒后自动重启...")
        _watch_stop.wait(10)
        if _watch_stop.is_set():
            return
        try:
            # 重拉订阅（防止订阅更新）
            raw = _fetch_subscription(_sub_url, retries=3)
            cfg = _patch_config(raw)
            os.makedirs(CONFIG_DIR, exist_ok=True)
            from core.atomic_io import atomic_write_text
            atomic_write_text(CONFIG_FILE, cfg)
            if _launch_mihomo():
                logger.info("✅ mihomo 已自动重启")
            else:
                logger.error("❌ mihomo 自动重启失败，10 秒后再试")
        except Exception as e:
            logger.error(f"❌ mihomo 看护重启异常: {e}")


def start() -> bool:
    """启动内置 mihomo。返回 True=已就绪/不需要代理，False=失败"""
    global _watch_thread, _sub_url
    try:
        from dotenv import load_dotenv
        load_dotenv(".env", override=False)
    except Exception:
        pass
    # [FIX-20261209-A5] 改成明确 opt-in：只有显式写 1/true/yes/on 才启动内置 mihomo。
    #   原实现默认 "1"（开）且只认 == "0"，.env.example 那行是空值 → 空值被当成"开"，
    #   去启一个包里不存在的二进制，代理失败后退回直连。现网 .env 写的是 0，行为不变。
    _mihomo_on = os.getenv("MIHOMO_ENABLED", "0").strip().lower() in ("1", "true", "yes", "on")
    if not _mihomo_on:
        logger.info("🔌 内置mihomo未显式启用（MIHOMO_ENABLED 需为 1），跳过（走外部代理/直连）")
        return True


    sub_url = os.getenv("SUB_URL", "").strip()
    if not sub_url:
        logger.info("🔌 未配置 SUB_URL，跳过内置代理（直连模式）")
        return True

    # 支持多订阅（逗号分隔），合并所有节点
    sub_urls = [u.strip() for u in sub_url.split(",") if u.strip()]
    global _sub_url
    _sub_url = sub_urls[0]  # 记住第一个，看护时重拉

    try:
        # 1. 拉所有订阅，合并可用配置
        logger.info(f"📥 拉取 {len(sub_urls)} 个代理订阅...")
        raw = None
        for i, url in enumerate(sub_urls, 1):
            try:
                # [FIX-20261024-B-06] 订阅地址含 token，日志只打 host 或去 query 的路径
                from urllib.parse import urlparse
                _pu = urlparse(url)
                _log_url = f"{_pu.scheme}://{_pu.hostname}{_pu.path}" if _pu.hostname else "***"
                logger.info(f"  尝试订阅 {i}/{len(sub_urls)}: {_log_url}")
                raw = _fetch_subscription(url, retries=2)
                _sub_url = url  # 记住成功的那个
                break
            except Exception as e:
                logger.warning(f"  ❌ 订阅 {i} 失败: {e}")
                continue

        if raw is None:
            logger.error("❌ 所有订阅都拉取失败，请检查网络或订阅地址")
            return False

        # 2. 处理配置
        os.makedirs(CONFIG_DIR, exist_ok=True)
        cfg = _patch_config(raw)
        logger.info("✅ 订阅配置已处理（端口改 7897，测间隔 60 秒）")

        # [FIX-20261212-R4] 原子写 mihomo 配置：写半截会导致看护重启直接起不来
        from core.atomic_io import atomic_write_text
        atomic_write_text(CONFIG_FILE, cfg)

        # 3. 拉起 mihomo
        logger.info("🚀 启动内置 mihomo")
        if _launch_mihomo():
            logger.info(f"✅ 内置代理已就绪: http://127.0.0.1:{PROXY_PORT}")
            if not os.getenv("PROXY"):
                os.environ["PROXY"] = f"http://127.0.0.1:{PROXY_PORT}"
            # 4. 启动看护线程
            _watch_stop.clear()
            _watch_thread = threading.Thread(target=_watch_loop, daemon=True, name="mihomo-watch")
            _watch_thread.start()
            return True
        else:
            logger.error("❌ mihomo 启动超时，7897 端口未就绪")
            return False

    except Exception as e:
        logger.error(f"❌ 内置代理启动失败: {e}")
        return False


def stop():
    """停止 mihomo"""
    global _proc, _watch_thread
    _watch_stop.set()
    if _watch_thread:
        _watch_thread.join(timeout=3)
    if _proc and _proc.poll() is None:
        _proc.terminate()
        try:
            _proc.wait(timeout=5)
        except Exception:
            _proc.kill()
        logger.info("🛑 内置 mihomo 已停止")
    _proc = None
    _watch_thread = None
