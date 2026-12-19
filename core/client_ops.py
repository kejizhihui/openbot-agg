# core/client_ops.py
"""
【core 统一 Telegram 客户端调用】
所有"发请求等响应"的 client 调用（取消息等）都走这里，
用全局锁保证同一时刻只有一个协程在 MTProto 连接上等待响应，
避免 Telethon 单连接并发冲突：
    RuntimeError: readexactly() called while another coroutine is already waiting
    for incoming data
（多个协程同时读同一连接 → 撞车 → 连接被关 → 重连 → 死循环刷错）

边界：
- 只锁"单次往返"级操作（取消息，毫秒~秒级），绝不锁 download_media 长传输 /
  iter_messages 长遍历（会把并发下载/扫描锁死）。
- core 模块不会被热重载，模块级锁状态跨插件重载存活。
"""
import asyncio
import logging
import os

from core import client_gate

logger = logging.getLogger(__name__)

# 单次 MTProto 读请求超时：断网时 telethon 的 get_messages/get_entity 可能挂起不抛错，
# 若不加超时，全局读锁（_client_call_lock）会被永久持有 → 所有读操作排队卡死 → bot 假死。
# 超时后抛 asyncio.TimeoutError，调用方（下载引擎/扫描器）按网络错误处理（等待恢复重试）。
READ_TIMEOUT = int(os.getenv("DL_API_TIMEOUT", "30"))

# 全局读锁：一次只允许一个协程在 MTProto 连接上发请求等响应
# （取消息/取实体/扫描分页/计数全部串行到这一把锁，消除并发读连接 readexactly 撞车）
global_read_lock = asyncio.Lock()
_client_call_lock = global_read_lock  # 旧名兼容（download_engine 等仍引用）


async def _read_call(coro):
    """读请求统一入口（[FIX-20261212-R4]）：先吃全局速率预算，再进并发闸门，最后拿读锁。
    加锁顺序固定 预算 → 信号量 → 读锁，与写请求（预算 → 信号量）一致，不会反向等死。"""
    await client_gate.wait_budget()
    async with client_gate.gate_semaphore:
        async with _client_call_lock:
            return await asyncio.wait_for(coro, timeout=READ_TIMEOUT)


async def get_messages(client, *args, **kwargs):
    """带全局锁的 get_messages：并发下载/转发/收藏夹取消息时不会撞同一个连接。

    用法与 client.get_messages 完全一致，替换调用即可：
        m = await get_messages(client, chat_id, ids=msg_id)
    """
    return await _read_call(client.get_messages(*args, **kwargs))


async def get_entity(client, *args, **kwargs):
    """带全局锁的 get_entity（同为单次往返，低频但同样会撞连接）。"""
    return await _read_call(client.get_entity(*args, **kwargs))


async def get_me(client):
    """带全局锁的 get_me（取当前登录账号信息，单次往返）。"""
    return await _read_call(client.get_me())


async def get_permissions(client, entity, *args, **kwargs):
    """带全局锁的 get_permissions（查某群/用户权限，单次往返）。"""
    return await _read_call(client.get_permissions(entity, *args, **kwargs))


async def get_participants(client, *args, **kwargs):
    """带全局锁的 get_participants（查群成员，单次往返返回一页）。"""
    return await _read_call(client.get_participants(*args, **kwargs))


async def get_dialogs(client):
    """带全局锁的 get_dialogs（取全部对话框列表，单次往返）。"""
    return await _read_call(client.get_dialogs())


async def send_file(client, *args, **kwargs):
    """带全局闸门的 send_file：给原本无保护的发送加上限流，避免并发发送撞连接/打爆。
    内部不再叠加读锁（发送前取消息是顺序执行），进闸门即可。"""
    return await client_gate.gated_call(client.send_file, *args, **kwargs)


async def send_message(client, *args, **kwargs):
    """带全局闸门的 send_message（文本/文字类消息发送）。"""
    return await client_gate.gated_call(client.send_message, *args, **kwargs)


async def forward_messages(client, *args, **kwargs):
    """带全局闸门的 forward_messages（转发消息）。"""
    return await client_gate.gated_call(client.forward_messages, *args, **kwargs)


async def delete_messages(client, *args, **kwargs):
    """带全局闸门的 delete_messages（删消息）。"""
    return await client_gate.gated_call(client.delete_messages, *args, **kwargs)


async def delete_dialog(client, *args, **kwargs):
    """带全局闸门的 delete_dialog（删除整个对话/退群清空）。"""
    return await client_gate.gated_call(client.delete_dialog, *args, **kwargs)


async def kick_participant(client, *args, **kwargs):
    """带全局闸门的 kick_participant（移出群成员）。"""
    return await client_gate.gated_call(client.kick_participant, *args, **kwargs)


async def edit_permissions(client, *args, **kwargs):
    """带全局闸门的 edit_permissions（改群成员权限）。"""
    return await client_gate.gated_call(client.edit_permissions, *args, **kwargs)


async def invoke(client, request):
    """带全局闸门的 client(request)：统一收口 Telethon TL Request 直连（设管理员/拉人/改头像等）。"""
    # Telethon 2.x 已移除 client.invoke()，改用 await client(request)（client 本身可调用）
    return await client_gate.gated_call(client, request)


async def upload_file(client, *args, **kwargs):
    """带全局闸门的 upload_file（上传媒体文件到 Telegram）。"""
    return await client_gate.gated_call(client.upload_file, *args, **kwargs)
