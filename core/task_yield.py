#openbot\core\task_yield.py
"""后台任务「让行命令」协调器 —— 根治「转发/下载/扫描占满连接池，命令饿死无响应」。

背景（2026-10-05 巡检确诊）：
- 转发任务用 MTProto(telethon) 高频并发请求，加上 Bot API 侧每次新建连接(禁用keep-alive)，
  把事件循环/连接资源占满 → get_updates 长轮询 + 命令请求排队，
  日志铁证「00:36:49 Pool timeout: All connections in the connection pool are occupied」，
  表现为 /ping 等所有命令无响应；停止转发立即恢复。
- 旧方案「僵死检测+重启轮询」(client_manager.bak_stuck2) 是治标：处理结果不治根源，高频转发时反复复发。

根治方案（用户拍板）：命令让行/优先，全盘统一策略。
- 命令/回调一进入系统 → 置"命令活跃"标志，处理完清除。
- 转发/下载/监听/扫描等后台任务在每个节流间隔调用 yield_to_command()：
  检测到命令在跑 → 自身暂停最多 N 秒让命令完成；命令结束立即恢复。
这样命令永远能插队，后台任务主动让行，而非抢占资源饿死命令。

用法：
- 命令侧（client_manager.process_update 已挂钩）：任务开始时 set_command_active()，结束 clear_command_active()。
- 后台任务侧（promote_engine._run_items、download_engine、media_scanner 等）：
     from core import task_yield
     await task_yield.yield_to_command(wait=2.0)
"""
import asyncio
import logging

logger = logging.getLogger(__name__)

# 命令活跃计数：>0 表示当前有命令/回调正在处理（后台任务应让行）
_command_active = 0


def set_command_active():
    """命令/回调开始处理时调用：标记命令活跃，后台任务将让行。"""
    global _command_active
    _command_active += 1


def clear_command_active():
    """命令/回调处理结束时调用：清除命令活跃标记。"""
    global _command_active
    if _command_active > 0:
        _command_active -= 1


async def yield_to_command(wait: float = 2.0):
    """后台任务节流点调用：若当前有命令在跑，则让行最多 wait 秒等命令完成。
    命令结束(标志清零)立即恢复；命令迟迟不结束最多等 wait 秒后放行(防后台停滞)。
    参数 wait：单次让行的最大等待秒数，默认 2.0（一次转发节流间隔让出给命令）。"""
    if _command_active <= 0:
        return
    waited = 0.0
    step = 0.1
    while _command_active > 0 and waited < wait:
        await asyncio.sleep(step)
        waited += step
    if _command_active > 0:
        # 命令还在跑但已到让行上限，放行（不无限拖住后台任务）
        logger.debug("命令让行达上限(%.1fs)，后台任务恢复", wait)
