# -*- coding: utf-8 -*-
# [FIX-20261024-B-18] 命名澄清：本模块非"看门狗"（不做网络重建/断连检测），
#   而是纯 NewMessage 事件驱动的自动监听下载器——监听群/频道新消息，命中 watch 配置即下载。
#   保留 watch_monitor 名称以避免引用链改动。
"""core/watch_monitor.py —— 群/频道自动监听核心（core 系统层）"""
import asyncio
from core import client_ops
import logging
import os

from core.database import (
    JOB_CANCELLED, JOB_DONE, JOB_PAUSED,
    _extract_media_id, add_task, get_job, is_media_downloaded,
)
from core.download_engine import _download_single_file
from core.client_ops import READ_TIMEOUT

logger = logging.getLogger(__name__)

WATCH_MONITORS = {}
_grouped_cache = {}
_manager = None

# [FIX-20261209-A3] 监听去重所需状态：
#   _WATCH_EVENT_CLIENT 记录"当前这些 handler 挂在哪个 client 实例上"。MTProto 断线重连会重建
#   client 对象，旧实例上的 handler 随实例废弃 → client 变了必须把自己这套映射清空重挂，
#   否则重连后群监听会静默消失。
#   _WATCH_EVENTS 保存每个群自己的 NewMessage 过滤器，注销时才能只摘掉这一个群。
_WATCH_EVENT_CLIENT = None
_WATCH_EVENTS = {}


def _sync_watch_client(client):
    """[FIX-20261209-A3] client 实例变了（重连/重建）就清空本地监听映射。"""
    global _WATCH_EVENT_CLIENT
    if _WATCH_EVENT_CLIENT is client:
        return
    _WATCH_EVENTS.clear()
    _WATCH_EVENT_CLIENT = client

# 下载数据目录：统一用 core.database.DATA_DIR
from core.database import DATA_DIR as _DL_DIR

def setup(manager):
    global _manager
    _manager = manager

def _media_pass_filter(media, job_tag):
    from telethon import types
    if not isinstance(media, (types.MessageMediaDocument, types.MessageMediaPhoto)):
        return False
    # [2026-12-08] 与 run_job 口径统一：类型词可在 tag 中与其他筛选组合，逐 token 找
    media_type = None
    for _tok in (job_tag or "").split():
        if _tok.lower() in ("video", "photo"):
            media_type = _tok.lower()
            break
    if media_type == "video":
        if not isinstance(media, types.MessageMediaDocument):
            return False
        return media.document and "video" in (media.document.mime_type or "")
    if media_type == "photo":
        if isinstance(media, types.MessageMediaPhoto):
            return True
        if isinstance(media, types.MessageMediaDocument):
            return media.document and "image" in (media.document.mime_type or "")
        return False
    return True

async def _send_grouped_to_saved(client, msgs):
    """批量发送相册到收藏夹，保留所有原标签"""
    try:
        media_list = [m.media for m in msgs]
        caption = msgs[0].message or None
        await client_ops.send_file(client, "me", media_list, caption=caption)
        logger.info(f"✅ 相册批量发送成功，共{len(msgs)}个文件到收藏夹")
        return True
    except Exception as e:
        logger.error(f"❌ 相册批量发送失败，降级单条发送: {e}")
        for m in msgs:
            await _send_to_saved_smart(client, m)
        return True

async def _send_to_saved_smart(client, msg):
    """智能发送到收藏夹：直接发media秒发，失败（保护群）降级下载后上传"""
    from telethon import types
    try:
        await client_ops.send_file(client, "me", msg.media, caption=(msg.message or None))
        logger.info(f"✅ 监听秒发成功到收藏夹 chat_id={msg.chat_id} msg_id={msg.id}")
        return True
    except Exception as e:
        err = str(e).lower()
        if not any(k in err for k in ("protected", "forward")):
            logger.error(f"❌ 监听发送失败（非保护错误）: {e}")
            return False
        logger.info(f"⚠️ 该群禁止转发，降级下载后上传: {e}")
    # 降级：下载→上传
    try:
        tmp_dir = os.path.join(_DL_DIR, f"tmp_watch_{msg.chat_id}_{msg.id}")
        os.makedirs(tmp_dir, exist_ok=True)
        path = await client.download_media(msg, file=tmp_dir + "/")
        await client_ops.send_file(client, "me", path, caption=(msg.message or None))
        logger.info(f"✅ 降级上传成功到收藏夹 chat_id={msg.chat_id} msg_id={msg.id}")
        return True
    except Exception as e:
        logger.error(f"❌ 降级上传失败: {e}")
        return False
    finally:
        try:
            import shutil
            if os.path.exists(tmp_dir):
                shutil.rmtree(tmp_dir, ignore_errors=True)
        except Exception:
            pass

async def handle_watch_message(event):
    """群/频道新消息事件处理"""
    from telethon import types
    chat_id = int(event.chat_id)
    # 直接用原生Telethon格式匹配，不做任何转换，和注册时的key完全一致
    jid = WATCH_MONITORS.get(chat_id)
    if not jid:
        return

    if not event.message.media:
        return
    if not isinstance(event.message.media, (types.MessageMediaDocument, types.MessageMediaPhoto)):
        return

    job = get_job(jid)
    if not job or job["status"] in (JOB_PAUSED, JOB_CANCELLED, JOB_DONE):
        if not job or job["status"] in (JOB_CANCELLED, JOB_DONE):
            WATCH_MONITORS.pop(chat_id, None)
        return

    if not _media_pass_filter(event.message.media, job.get("tag")):
        return

    msg = event.message
    client = event.client

    # 直接用原生chat_id查look.db.dialogs表（存的就是原生-100格式）
    forward_saved = 0
    download_local = 1
    try:
        from core.web_bridge import _look_db_conn
        conn = _look_db_conn()
        if conn:
            row = conn.execute("SELECT forward_saved, download_local FROM dialogs WHERE chat_id=?", (chat_id,)).fetchone()
            conn.close()
            if row:
                forward_saved = row[0] or 0
                download_local = row[1] or 1
                logger.info(f"gfiles监听设置 chat_id={chat_id} forward={forward_saved} download={download_local}")
    except Exception as e:
        logger.error(f"读gfiles监听设置失败: {e}")

    # 勾选了转发：智能发送到收藏夹
    if forward_saved:
        grouped_id = getattr(msg, 'grouped_id', None)
        if grouped_id:
            cache_key = (chat_id, grouped_id)
            if cache_key not in _grouped_cache:
                _grouped_cache[cache_key] = []
                async def _flush_group():
                    await asyncio.sleep(float(os.getenv("WATCH_GROUP_FLUSH_SEC", "2")))
                    msgs = _grouped_cache.pop(cache_key, [])
                    if msgs:
                        await _send_grouped_to_saved(client, msgs)
                from core.utils import create_task_safe
                create_task_safe(_flush_group())
            _grouped_cache[cache_key].append(msg)
        else:
            await _send_to_saved_smart(client, msg)

    # 没勾选下载：直接返回
    if not download_local:
        return

    # ===== 下载逻辑 =====
    media_id = _extract_media_id(msg.media)
    if media_id and is_media_downloaded(media_id):
        logger.info(f"⏭️ 监听去重跳过 chat_id={chat_id} msg_id={msg.id} media_id={media_id}")
        return

    try:
        source_name = job.get("source", "")
        file_name = f"{msg.id}"
        file_size = 0
        from telethon import types
        if isinstance(msg.media, types.MessageMediaDocument):
            file_size = msg.media.document.size or 0
            for a in msg.media.document.attributes:
                if isinstance(a, types.DocumentAttributeFilename):
                    file_name = a.file_name
        elif isinstance(msg.media, types.MessageMediaPhoto):
            file_name = f"photo_{msg.id}.jpg"

        tid = add_task(jid, msg.id, chat_id, source_name, file_name, file_size, media_id)
        logger.info(f"📥 监听新文件已登记 jid={jid} tid={tid} file={file_name}")

        # 后台下载
        # ★ 修复(2026-10-05)：_download_single_file 签名是 (client, jid, tid, msg_id, chat_id, chat_name)，
        #   原代码传 (_manager, tid, msg) 参数全错位 → 必然 TypeError → 监听新文件下载从未成功。
        #   改为传真实 client + jid + tid + msg.id + 原生chat_id + 源名。
        async def _download_watch_file(tid, msg):
            try:
                client = _manager.mtproto_client.client
                await _download_single_file(client, jid, tid, msg.id, int(msg.chat_id), source_name)
                logger.info(f"✅ 监听文件下载完成 tid={tid}")
            except Exception as e:
                logger.error(f"❌ 监听文件下载失败 tid={tid}: {e}")

        from core.utils import create_task_safe
        create_task_safe(_download_watch_file(tid, msg))
    except Exception as e:
        logger.error(f"❌ 监听处理新消息失败: {e}")


# ===================== 注册/注销监听 =====================

async def register_watch_by_job(manager, jid):
    """根据job注册群/频道监听"""
    global _manager
    _manager = manager

    job = get_job(jid)
    if not job:
        raise ValueError(f"任务 #{jid} 不存在")

    source = job.get("source", "")
    # source格式：chat_id 或 t.me链接
    try:
        chat_id = int(source)
    except ValueError:
        # t.me链接解析
        from core.download_runner import parse_link
        entity_key = parse_link(source)
        client = manager.mtproto_client.client
        entity = await asyncio.wait_for(client_ops.get_entity(client, entity_key), timeout=READ_TIMEOUT)
        chat_id = int(entity.id)
        # 超级群补-100前缀
        if hasattr(entity, 'megagroup') or hasattr(entity, 'broadcast'):
            chat_id = int(f"-100{chat_id}")

    # 注册事件监听（每个群单独 add_event_handler，不 remove 已有 handler：
    #   handle_watch_message 内部靠 WATCH_MONITORS[chat_id] 分发，多群各自注册互不干扰，
    #   若 remove 不带 event 会清掉其它群的监听，导致多群监听退化到只剩最后一个）
    client = manager.mtproto_client.client

    # [FIX-20261209-A3b] 同一 client 上同一个群只挂一个 handler：
    #   原实现每次 register 都 add_event_handler，一条新消息触发多个回调 → 重复登记下载。
    _sync_watch_client(client)

    WATCH_MONITORS[chat_id] = jid

    from telethon import events
    if chat_id in _WATCH_EVENTS:
        logger.info(f"👂 群监听已存在，跳过重复注册 jid={jid} chat_id={chat_id}")
        return
    _ev = events.NewMessage(incoming=True, chats=[chat_id])
    client.add_event_handler(handle_watch_message, _ev)
    _WATCH_EVENTS[chat_id] = _ev

    logger.info(f"👂 群监听已注册 jid={jid} chat_id={chat_id}")


def unregister_watch_by_job(jid):
    """根据job注销群监听"""
    to_remove = []
    for chat_id, _jid in list(WATCH_MONITORS.items()):
        if _jid == jid:
            to_remove.append(chat_id)

    for chat_id in to_remove:
        WATCH_MONITORS.pop(chat_id, None)
        # [FIX-20261209-A3c] 精确摘掉这个群的过滤器（旧实现只在"全部注销完"才整体摘，
        #   其它群还在监听时被注销群的 handler 会残留，继续触发）。
        _ev = _WATCH_EVENTS.pop(chat_id, None)
        if _ev is not None:
            try:
                if _manager and _manager.mtproto_client:
                    _manager.mtproto_client.client.remove_event_handler(handle_watch_message, _ev)
            except Exception:
                pass

    logger.info(f"👂 群监听已注销 jid={jid} 共{len(to_remove)}个群")
