# openbot/core/client_gate.py
"""【core 全局客户端闸门】统一限流"打 Telegram 的瞬时往返"请求。

背景（2026-10-05 并发诊断，用户拍板方案 A）：
- 项目此前只有 core/client_ops.py 的一把全局读锁（get_messages/get_entity 串行），
  但"发送"（send_file/send_message）完全没保护，且存在几处 client.get_entity 直连漏网。
- 结果：手动转发（process_promote 限领 3 任务并行）+ 自动监听转发（_on_new_message
  挂事件）同时开 → 多条协程并发抢同一条 MTProto 连接 → readexactly 窜线 / 静默空结果 /
  连接被打爆 → 命令饿死。
- 本闸门：所有"发请求等响应"的瞬时 client 调用（取消息/取实体/发送）统一收口，
  用一把全局信号量限制同一时刻最多 N 个真正打 Telegram 的请求，其余排队。
  命令天然排在闸门里、随时可进（配合 core/task_yield.py 命令让行，双保险）。

[FIX-20261212-R4] 增加统一"每秒预算 + FloodWait 全局冷却"：
- 原来只有并发上限（6 个同时在途），没有速率上限：短时间刷几百个请求
  （群统计、批量转发、扫描分页）照样能把账号打进 FloodWait。
- 现在所有经过 gated_call 的请求先过令牌桶（默认 20 次/秒、突发 10），
  超预算就排队等，不是直接打出去。
- 任何调用撞上 FloodWait，就把"全局冷却截止时间"推后（最多 60s），
  其它协程在冷却期内全部等待——不会一边被限流一边继续硬打。
- 读请求（get_messages/get_entity 等）也从 client_ops 统一进 gated_call，
  避免"读写两张皮"：写受限、读不限。

边界（防死锁/防额度浪费，务必遵守）：
- 只包"单次往返"级操作（取消息/取实体/发送，毫秒~秒级）。
- 绝不包 download_media 长传输 / iter_messages 长遍历 / 分块下载——它们走
  core/download_engine.py 自己的 task_semaphore + chunk_semaphore，不重复进闸。
- 加锁顺序固定：令牌桶 → 并发信号量 → 读锁。禁止反向（否则会互相等死）。
- core 模块不会被热重载：信号量/令牌桶实例用 globals() 保留，跨插件热重载不重建。
"""
import asyncio
import logging
import os
import time

logger = logging.getLogger(__name__)

# 全局并发上限：同一时刻最多 N 个"打 Telegram 的瞬时往返"请求（.env 可调）
GATE_CONCURRENCY = int(os.getenv("CLIENT_CONCURRENCY", "6"))

# 统一速率预算：每秒最多 N 次请求，允许短突发 BURST 次（.env 可调）
GATE_RPS = float(os.getenv("CLIENT_RPS", "20"))
GATE_BURST = float(os.getenv("CLIENT_BURST", "10"))
# 撞 FloodWait 后全局冷却上限（秒）：超过这个值就不全等，避免一条超长限流把整机停住
GATE_FLOOD_MAX = float(os.getenv("CLIENT_FLOOD_MAX", "60"))

# 全局闸门信号量（热重载保护：core 模块不被热重载，globals() 检查保留状态）
if "gate_semaphore" not in globals():
    gate_semaphore = asyncio.Semaphore(GATE_CONCURRENCY)

# 令牌桶状态
if "_gate_tokens" not in globals():
    _gate_tokens = GATE_BURST
if "_gate_last_ts" not in globals():
    _gate_last_ts = time.monotonic()
if "_gate_flood_until" not in globals():
    _gate_flood_until = 0.0
if "_gate_lock" not in globals():
    _gate_lock = asyncio.Lock()


async def wait_budget():
    """等一个请求额度：先看全局 FloodWait 冷却，再按令牌桶排队。
    返回时表示"可以发一个请求了"。"""
    global _gate_tokens, _gate_last_ts
    while True:
        async with _gate_lock:
            now = time.monotonic()
            if now < _gate_flood_until:
                wait = _gate_flood_until - now
            else:
                _gate_tokens = min(GATE_BURST, _gate_tokens + (now - _gate_last_ts) * GATE_RPS)
                _gate_last_ts = now
                if _gate_tokens >= 1:
                    _gate_tokens -= 1
                    return
                wait = (1 - _gate_tokens) / max(GATE_RPS, 0.1)
        # 睡一小段再抢，避免一堆协程空转（最长 5s，便于及时响应取消）
        await asyncio.sleep(max(0.01, min(wait, 5.0)))


def note_flood(seconds):
    """记录一次 FloodWait：把全局冷却截止时间往后推（不超过上限）。"""
    global _gate_flood_until
    try:
        sec = float(seconds or 0)
    except Exception:
        sec = 0
    sec = max(0.0, min(sec, GATE_FLOOD_MAX))
    if sec <= 0:
        return
    until = time.monotonic() + sec
    if until > _gate_flood_until:
        _gate_flood_until = until
        logger.warning(f"⏳ MTProto 撞上限流，全局冷却 {sec:.0f}s（所有请求统一退避）")


async def gated_call(fn, *args, **kwargs):
    """在全局闸门内执行一次 client 调用：等预算 → acquire → 执行 → release。

    用 async with 保证：任务被取消/异常时信号量一定归还，不会泄漏占死闸门。
    FloodWait 异常会记一次全局冷却（Telethon 自己也会睡，这里是给"其它协程"看的）。
    """
    await wait_budget()
    async with gate_semaphore:
        try:
            return await fn(*args, **kwargs)
        except Exception as e:
            if "flood" in type(e).__name__.lower():
                note_flood(getattr(e, "seconds", 5) or 5)
            raise
