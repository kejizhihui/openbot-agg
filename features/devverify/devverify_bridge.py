# -*- coding: utf-8 -*-
"""
【devverify 请求桥】主进程 on-demand 消费（无轮询）
消费 data/look.db 里 devverify_requests 表的请求，执行后写回结果。

架构（与项目重构一致）：
  - 单进程运行，复用主进程已登录的 MTProto client / Bot API
  - on-demand 触发：写入请求时同步唤醒本循环立即消费（无 2 秒轮询）
  - 数据收口：DB 全部在 data/，下载目录在 download/（复用 core.database 常量）

谁写请求：
  A. web 路由（挂主进程 7777）→ 直接 await process_request 同步返回
  B. AI 直接 SQL insert devverify_requests 表 → 写表后 set _wakeup 唤醒本循环处理
"""
import asyncio
from core import client_ops
import json
import logging
import os
import sqlite3
from datetime import datetime, timedelta

from core.database import DATA_DIR, DOWNLOAD_DIR

logger = logging.getLogger(__name__)

LOOK_DB_PATH = os.path.join(DATA_DIR, "look.db")

# [FIX-20261202-R11] 发文件路径白名单（HTTP 路由已校验，这里再守一道：
#   AI 直接往 devverify_requests 表插一条请求也能绕过路由，桥自己必须校验）。
_ALLOWED_SEND_DIRS = [os.path.abspath(DOWNLOAD_DIR), os.path.abspath(DATA_DIR)]


def _safe_local_path(p):
    """只允许 download/ 与 data/ 下的真实文件；返回绝对路径，不合规返回 None。
    （只限目录不限后缀：目录已经卡死，后缀白名单会误伤用户自己的文件类型。）"""
    if not p:
        return None
    try:
        full = os.path.abspath(str(p))
        real = os.path.realpath(full)
    except Exception:
        return None
    ok_dir = False
    for d in _ALLOWED_SEND_DIRS:
        if real == d or real.startswith(d + os.sep):
            ok_dir = True
            break
    if not ok_dir or not os.path.isfile(real):
        return None
    return real

REQ_PENDING = 0
REQ_RUNNING = 1
REQ_DONE = 2
REQ_FAILED = 3

# on-demand 唤醒事件（无轮询：插入请求时 set，消费循环 wait）
_wakeup = asyncio.Event()


def _get_conn():
    conn = sqlite3.connect(LOOK_DB_PATH, timeout=30)
    try:
        conn.execute("PRAGMA journal_mode=WAL")
    except Exception:
        pass
    return conn


def ensure_table():
    conn = _get_conn()
    try:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS devverify_requests (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                type TEXT,
                params TEXT DEFAULT '',
                status INTEGER DEFAULT 0,
                result TEXT DEFAULT '',
                created_at TEXT,
                updated_at TEXT
            )
        """)
        conn.commit()
    finally:
        conn.close()


# ===================== as_bot 发送辅助 =====================

async def _resolve_entity(manager, chat_id):
    client = manager.mtproto_client.client
    try:
        return await client_ops.get_entity(client, chat_id)
    except Exception as _e1:
        # [FIX-BETA.1.98] 全新登录的会话没有实体缓存，只按 id 解析会报
        # "Could not find the input entity for PeerUser(...)"。
        # 兜底：先拉一次对话列表把实体缓存补齐，再重试；仍失败才退回裸 id。
        try:
            _dlgs = await asyncio.wait_for(client.get_dialogs(limit=None), timeout=30)
            logger.info(f"🔁 实体缓存补齐（拉取 {len(_dlgs)} 个对话），重试解析 chat_id={chat_id}")
            return await client_ops.get_entity(client, chat_id)
        except Exception as _e2:
            logger.warning(f"⚠️ 实体解析仍失败 chat_id={chat_id}: 首次={_e1} 兜底={_e2}")
            return chat_id


async def _send_as(manager, chat_id, text, as_bot=False):
    """发消息：as_bot=True 用 Bot API（bot 发）；False 用用户 MTProto 会话"""
    if as_bot:
        bot = manager.bot_app.bot
        try:
            await bot.get_chat(chat_id)  # 先刷新 bot 对该群的实体缓存（刚拉进群会 Chat not found）
        except Exception as e:
            return {"error": f"bot 未识别该群(可能刚被拉入或不在群内): {e}"}
        msg = await bot.send_message(chat_id, text)
        return {"message_id": msg.message_id}
    client = manager.mtproto_client.client
    entity = await _resolve_entity(manager, chat_id)
    msg = await client_ops.send_message(client, entity, text)
    return {"message_id": msg.id}


async def _send_file_as(manager, chat_id, file_path, caption=None, as_bot=False):
    if as_bot:
        bot = manager.bot_app.bot
        try:
            await bot.get_chat(chat_id)  # 刷新 bot 对该群的实体缓存
        except Exception as e:
            return {"error": f"bot 未识别该群(可能刚被拉入或不在群内): {e}"}
        msg = await bot.send_document(chat_id, file_path, caption=caption)
        return {"message_id": msg.message_id}
    client = manager.mtproto_client.client
    entity = await _resolve_entity(manager, chat_id)
    msg = await client_ops.send_file(client, entity, file_path, caption=caption)
    return {"message_id": msg.id}


# ===================== 核心请求处理 =====================

async def process_request(manager, req_type, params):
    """处理单个请求。params: dict"""
    client = manager.mtproto_client.client

    # ===== 读操作 =====
    if req_type == "chat_info":
        chat_id = int(params.get("chat_id"))
        entity = await client_ops.get_entity(client, chat_id)
        return {
            "id": entity.id,
            "title": getattr(entity, "title", None),
            "type": type(entity).__name__,
            "username": getattr(entity, "username", None),
            "participants_count": getattr(entity, "participants_count", None),
        }

    elif req_type == "chat_permissions":
        chat_id = int(params.get("chat_id"))
        bot = await client_ops.get_me(client)
        entity = await client_ops.get_entity(client, chat_id)
        participant = await client_ops.get_permissions(client, entity, bot)
        return {
            "can_send_messages": bool(getattr(participant, "send_messages", None)),
            "can_send_media": bool(getattr(participant, "send_media", None)),
            "can_delete_messages": bool(getattr(participant, "delete_messages", None)),
        }

    elif req_type == "chat_messages":
        chat_id = int(params.get("chat_id"))
        limit = int(params.get("limit", 20))
        messages = await client_ops.get_messages(client, chat_id, limit=limit)
        result = []
        for msg in messages:
            item = {"id": msg.id, "out": msg.out, "text": msg.text or "",
                    "has_media": msg.media is not None, "date": str(msg.date)}
            if msg.media:
                if hasattr(msg.media, "photo"):
                    item["media_type"] = "photo"
                elif hasattr(msg.media, "document"):
                    doc = msg.media.document
                    item["media_type"] = "document"
                    item["mime_type"] = getattr(doc, "mime_type", None)
                else:
                    item["media_type"] = type(msg.media).__name__
            result.append(item)
        return {"chat_id": chat_id, "count": len(result), "messages": result}


    elif req_type == "media_scan":
        # [ADD-20261227-R1] 只读诊断：扫聊天媒体，返回 msg_id / doc_id / size（不发送、不改库）
        chat_id = int(params.get("chat_id"))
        limit = int(params.get("limit", 2000))
        want = int(params.get("files", 100))
        oldest = bool(params.get("oldest"))
        ids_raw = str(params.get("ids") or "").strip()
        out = []
        scanned = 0

        def _pack(m):
            # [ADD-20261227-R2] 追加出处(fwd_from)字段，只读诊断
            if not m:
                return None
            fwd = getattr(m, "fwd_from", None)
            fid = getattr(fwd, "from_id", None)
            fname = getattr(fwd, "from_name", None)
            fdate = getattr(fwd, "date", None)
            fpid = None
            try:
                if fid is not None:
                    from telethon import utils as _tu
                    fpid = _tu.get_peer_id(fid)
            except Exception:
                fpid = None
            base = {"msg_id": m.id, "fwd_id": fpid, "fwd_name": fname,
                    "fwd_date": str(fdate) if fdate else ""}
            if getattr(m, "media", None) is None:
                return dict(base, doc_id=0, size=0, mime="none", date=str(m.date))
            doc = getattr(m.media, "document", None)
            ph = getattr(m.media, "photo", None)
            if doc is not None:
                return dict(base, doc_id=doc.id, size=getattr(doc, "size", 0),
                            mime=getattr(doc, "mime_type", "") or "", date=str(m.date))
            if ph is not None:
                return dict(base, doc_id=ph.id, size=0, mime="photo", date=str(m.date))
            return dict(base, doc_id=0, size=0, mime="other", date=str(m.date))

        if ids_raw:
            wids = [int(x) for x in ids_raw.split(",") if x.strip().isdigit()]
            msgs = await client.get_messages(chat_id, ids=wids)
            for m in (msgs if isinstance(msgs, list) else [msgs]):
                scanned += 1
                p = _pack(m)
                if p:
                    out.append(p)
        else:
            async for m in client.iter_messages(chat_id, limit=limit, offset_id=0, reverse=oldest):
                scanned += 1
                p = _pack(m)
                if p:
                    out.append(p)
                    if len(out) >= want:
                        break
        return {"chat_id": chat_id, "scanned": scanned, "count": len(out), "oldest": oldest,
                "files": out}

    elif req_type == "chat_members":
        chat_id = int(params.get("chat_id"))
        entity = await client_ops.get_entity(client, chat_id)
        members = await client_ops.get_participants(client, entity, limit=int(params.get("limit", 50)))
        out = []
        for m in members:
            _p = getattr(m, "participant", None)
            _t = type(_p).__name__ if _p is not None else None
            if _t and "Creator" in _t:
                role = "creator"
            elif _t and "Admin" in _t:
                role = "admin"
            elif _t and "Self" in _t:
                role = "self"
            elif _t and "Left" in _t:
                role = "left"
            elif _t:
                role = "member"
            else:
                role = getattr(m, "role", None)
            out.append({"id": getattr(m, "id", None) or getattr(m, "user_id", None),
                        "username": getattr(m, "username", None),
                        "first_name": getattr(m, "first_name", None), "bot": getattr(m, "bot", False),
                        "role": role})
        return {"chat_id": chat_id, "count": len(out), "members": out}

    elif req_type == "bot_info":
        me = await client_ops.get_me(client)
        return {"id": me.id, "username": me.username, "first_name": me.first_name, "bot": me.bot}

    elif req_type == "bot_in_chats":
        # 统一读 data/look.db 的 dialogs 表（不自己拉 Telegram 列表）
        # [FIX-20261024-C-23] dialogs 表缺失时降级返回空列表，不裸抛 OperationalError
        conn = sqlite3.connect(LOOK_DB_PATH, timeout=10)
        conn.row_factory = sqlite3.Row
        try:
            try:
                rows = conn.execute("SELECT chat_id, chat_name, chat_type FROM dialogs ORDER BY chat_type, chat_name").fetchall()
            except sqlite3.OperationalError:
                logger.warning("dialogs 表不存在（可能尚未扫描），bot_in_chats 返回空列表")
                rows = []
        finally:
            conn.close()
        result = [{"id": r["chat_id"], "title": r["chat_name"], "type": r["chat_type"], "unread_count": 0} for r in rows]
        return {"count": len(result), "chats": result}

    elif req_type in ("bot_can_send", "bot_can_send_media"):
        chat_id = int(params.get("chat_id"))
        bot = await client_ops.get_me(client)
        entity = await client_ops.get_entity(client, chat_id)
        participant = await client_ops.get_permissions(client, entity, bot)
        if req_type == "bot_can_send":
            return {"chat_id": chat_id, "can_send_messages": bool(getattr(participant, "send_messages", None))}
        return {"chat_id": chat_id, "can_send_media": bool(getattr(participant, "send_media", None))}

    # ===== 写操作 =====
    elif req_type == "create_chat":
        title = (params.get("title") or "").strip()  # 清洗换行/首尾空白，防建群失败
        if not title:
            raise ValueError("缺少 title")
        # 清洗孤代理（lone surrogate），防止 Telegram 把群名序列化成乱码（?????）
        # 保留配对的 emoji，仅丢弃未配对的代理码元
        _buf, _i, _n = [], 0, len(title)
        while _i < _n:
            _cp = ord(title[_i])
            if 0xD800 <= _cp <= 0xDBFF:
                if _i + 1 < _n and 0xDC00 <= ord(title[_i + 1]) <= 0xDFFF:
                    _buf.append(title[_i]); _buf.append(title[_i + 1]); _i += 2
                else:
                    _i += 1  # 孤立高代理，丢弃
            elif 0xDC00 <= _cp <= 0xDFFF:
                _i += 1      # 孤立低代理，丢弃
            else:
                _buf.append(title[_i]); _i += 1
        title = "".join(_buf)
        kind = params.get("kind", "group")  # group=普通群, channel=频道
        usernames = params.get("usernames", [])
        users = []
        for u in usernames:
            try:
                users.append(await client_ops.get_entity(client, u))
            except Exception as e:
                logger.warning("获取用户 %s 失败: %s", u, e)

        if kind == "megagroup":
            # [FIX-20261227-C7] 一步创建超级群（megagroup=True），chat_id 转 -100xxx 形态
            from telethon.tl.functions.channels import CreateChannelRequest, EditAdminRequest
            from telethon.tl.types import ChatAdminRights
            res = await client_ops.invoke(client, CreateChannelRequest(
                title=title, about=params.get("about", ""), megagroup=True))
            raw_id = res.chats[0].id
            chat_id = int("-100" + str(raw_id))
            bot_added = False
            try:
                bot_username = manager.config.get("BOT_USERNAME", "")
                bot_entity = await client_ops.get_entity(client, f"@{bot_username}")
                rights = ChatAdminRights(post_messages=True, invite_users=True, pin_messages=True)
                await client_ops.invoke(client, EditAdminRequest(
                    channel=res.chats[0], user_id=bot_entity, admin_rights=rights, rank="bot"))
                bot_added = True
            except Exception as e:
                logger.warning("设 bot 为超级群管理员失败: %s", e)
            return {"chat_id": chat_id, "title": title, "bot_added": bot_added, "kind": "megagroup"}

        if kind == "channel":
            # ===== 创建真频道（megagroup=False）=====
            from telethon.tl.functions.channels import CreateChannelRequest, EditAdminRequest
            from telethon.tl.types import ChatAdminRights
            res = await client_ops.invoke(client, CreateChannelRequest(
                title=title, about=params.get("about", ""), megagroup=False))
            chat_id = None
            if getattr(res, "chats", None):
                chat_id = res.chats[0].id
            bot_added = False
            if chat_id:
                try:
                    bot_username = manager.config.get("BOT_USERNAME", "")
                    bot_entity = await client_ops.get_entity(client, f"@{bot_username}")
                    rights = ChatAdminRights(
                        post_messages=True, edit_messages=False, delete_messages=False,
                        invite_users=False, change_info=False, pin_messages=False,
                        manage_call=False, add_admins=False, anonymous=False)
                    await client_ops.invoke(client, EditAdminRequest(
                        channel=chat_id, user_id=bot_entity, admin_rights=rights, rank="bot"))
                    bot_added = True
                except Exception as e:
                    logger.warning("设 bot 为频道管理员失败: %s", e)
            return {"chat_id": chat_id, "title": title, "bot_added": bot_added, "kind": "channel"}

        # ===== 普通群 =====
        from telethon.tl.functions.messages import CreateChatRequest, AddChatUserRequest
        res = await client_ops.invoke(client, CreateChatRequest(users=users, title=title))
        # 用户 MTProto 创建群返回 InvitedUsers，其 .updates 是 Updates 对象
        # （内含 .chats 列表 与 .updates 列表）；bot 创建则直接是 .chats/.chat。
        chat_id = None
        if getattr(res, "chats", None):
            chat_id = res.chats[0].id
        elif getattr(res, "chat", None):
            chat_id = res.chat.id
        else:
            upd = getattr(res, "updates", None)  # Updates 对象
            chats = getattr(upd, "chats", None)
            if chats:
                chat_id = chats[0].id
            else:
                from telethon.tl.types import UpdateChatParticipants, UpdateNewMessage
                upd_list = getattr(upd, "updates", None)
                if isinstance(upd_list, (list, tuple)):
                    for u in upd_list:
                        if isinstance(u, UpdateChatParticipants):
                            chat_id = getattr(u.participants, "chat_id", None)
                            if chat_id:
                                break
                        if isinstance(u, UpdateNewMessage) and getattr(u.message, "peer_id", None):
                            p = u.message.peer_id
                            chat_id = getattr(p, "chat_id", None) or getattr(p, "channel_id", None)
                            if chat_id:
                                break

        # 自动把 bot 拉进群（README 承诺）
        bot_added = False
        if chat_id:
            try:
                # 从config读bot用户名，不硬编码
                bot_username = manager.config.get("BOT_USERNAME", "")
                bot_entity = await client_ops.get_entity(client, f"@{bot_username}")
                await client_ops.invoke(client, AddChatUserRequest(chat_id=chat_id, user_id=bot_entity, fwd_limit=0))
                bot_added = True
            except Exception as e:
                logger.warning("拉 bot 入群失败: %s", e)
        return {"chat_id": chat_id, "title": title, "bot_added": bot_added}

    elif req_type == "upgrade_group":
        # [FIX-20261227-C8] 普通群升级为超级群，返回 -100xxx 形态新 id
        from telethon.tl.functions.messages import MigrateChatRequest
        cid = int(params.get("chat_id"))
        res = await client_ops.invoke(client, MigrateChatRequest(chat_id=cid))
        new_id = None
        for ch in getattr(res, "chats", []):
            if getattr(ch, "megagroup", False):
                new_id = int("-100" + str(ch.id))
                break
        return {"old_chat_id": cid, "new_chat_id": new_id}

    elif req_type == "send_message":
        chat_id = int(params.get("chat_id"))
        text = params.get("text")
        if not text:
            raise ValueError("缺少 text")
        as_bot = bool(params.get("as_bot", False))
        return await _send_as(manager, chat_id, text, as_bot=as_bot)

    elif req_type == "send_file":
        chat_id = int(params.get("chat_id"))
        file_path = params.get("file_path")
        if not file_path:
            raise ValueError("缺少 file_path")
        # [FIX-20261202-R11] 桥内白名单（AI 直插表可绕过 HTTP 路由的校验）
        file_path = _safe_local_path(file_path)
        if not file_path:
            raise ValueError("file_path 不在 download/、data/ 白名单内，或不是允许的文件类型")
        as_bot = bool(params.get("as_bot", False))
        return await _send_file_as(manager, chat_id, file_path, params.get("caption"), as_bot=as_bot)

    elif req_type == "send_saved_media":
        # 从config读超管ID，不硬编码
        default_from_chat_id = int(manager.config.get("ADMIN_ID", "0") or 0)
        from_chat_id = int(params.get("from_chat_id", default_from_chat_id))
        message_id = int(params.get("message_id"))
        to_chat_id = int(params.get("to_chat_id"))
        caption = params.get("caption", None)
        src_msg = await client_ops.get_messages(client, from_chat_id, ids=message_id)
        if not src_msg or not src_msg.media:
            raise ValueError("源消息没有媒体内容")
        grouped_id = getattr(src_msg, "grouped_id", None)
        if grouped_id:
            album_msgs = await client_ops.get_messages(client, from_chat_id, limit=20)
            album_msgs = [m for m in album_msgs if getattr(m, "grouped_id", None) == grouped_id and m.media]
            all_hashtags = []
            for m in album_msgs:
                for w in (m.message or "").split():
                    if w.startswith("#") and w not in all_hashtags:
                        all_hashtags.append(w)
            if all_hashtags:
                caption = (caption + " " if caption else "") + " ".join(all_hashtags)
            if len(album_msgs) > 1:
                result = await client_ops.send_file(client, to_chat_id, album_msgs, caption=caption)
                return {"from_chat_id": from_chat_id, "message_id": message_id, "to_chat_id": to_chat_id,
                        "album_size": len(album_msgs),
                        "new_message_id": result[0].id if isinstance(result, list) else result.id}
        original_text = src_msg.message or ""
        hashtags = [w for w in original_text.split() if w.startswith("#")]
        if hashtags:
            caption = (caption + " " if caption else "") + " ".join(hashtags)
        result = await client_ops.send_file(client, to_chat_id, src_msg.media, caption=caption)
        return {"from_chat_id": from_chat_id, "message_id": message_id, "to_chat_id": to_chat_id, "new_message_id": result.id}

    elif req_type == "forward_message":
        from_chat_id = int(params.get("from_chat_id"))
        to_chat_id = int(params.get("to_chat_id"))
        raw = params.get("message_ids", params.get("message_id"))
        if isinstance(raw, (int, str)):
            raw = [raw] if isinstance(raw, int) else [int(x) for x in str(raw).split(",") if x.strip()]
        else:
            raw = list(raw or [])
        message_ids = [int(x) for x in raw]
        if not message_ids:
            raise ValueError("缺少 message_ids 或 message_id")
        result = await client_ops.forward_messages(client, to_chat_id, message_ids, from_chat_id)
        return {"from_chat_id": from_chat_id, "to_chat_id": to_chat_id, "message_ids": [m.id for m in result]}

    elif req_type == "add_user_to_chat":
        chat_id = int(params.get("chat_id"))
        user_id = params.get("user_id")
        from telethon.tl.functions.messages import AddChatUserRequest
        from telethon.tl.functions.channels import InviteToChannelRequest
        entity = await client_ops.get_entity(client, user_id)
        if chat_id < -1000000000000:
            # 超级群/频道
            chan = await client_ops.get_entity(client, chat_id)
            await client_ops.invoke(client, InviteToChannelRequest(channel=chan, users=[entity]))
        else:
            # 普通群（chat_id 去掉负号）
            await client_ops.invoke(client, AddChatUserRequest(chat_id=abs(chat_id), user_id=entity, fwd_limit=100))
        return {"chat_id": chat_id, "user_id": user_id, "added": True}

    elif req_type == "set_bot_admin":
        # 用用户 MTProto 给 bot 在指定群/频道设置管理员权限（审稿群可转发挂按钮、发布频道可发稿）
        chat_id = int(params.get("chat_id"))
        client = manager.mtproto_client.client
        bot_username = manager.config.get("BOT_USERNAME", "")
        bot_entity = await client_ops.get_entity(client, f"@{bot_username}")
        entity = await client_ops.get_entity(client, chat_id)
        etype = getattr(entity, "megagroup", None) or getattr(entity, "broadcast", None)
        if etype is not None and bool(etype):
            # 超级群 / 频道 → channels.EditAdminRequest（含发稿权限 post=True）
            from telethon.tl.functions.channels import EditAdminRequest
            from telethon.tl.types import ChatAdminRights
            rights = ChatAdminRights(
                post_messages=True, edit_messages=True, delete_messages=True,
                invite_users=True, change_info=True, pin_messages=True,
                manage_call=False, add_admins=False, anonymous=False)
            await client_ops.invoke(client, EditAdminRequest(channel=entity, user_id=bot_entity, admin_rights=rights, rank="bot"))
            return {"ok": True, "chat_id": chat_id, "admin": True, "type": "channel/supergroup"}
        # 普通群 → messages.EditChatAdminRequest
        from telethon.tl.functions.messages import EditChatAdminRequest
        await client_ops.invoke(client, EditChatAdminRequest(chat_id=entity.id, user_id=bot_entity, is_admin=True))
        return {"ok": True, "chat_id": chat_id, "admin": True, "type": "group"}

    elif req_type == "delete_chat":
        chat_id = int(params.get("chat_id"))
        await client_ops.delete_dialog(client, chat_id)
        return {"chat_id": chat_id, "deleted": True}

    elif req_type == "set_chat_photo":
        chat_id = int(params.get("chat_id"))
        photo_path = params.get("photo_path")
        # [FIX-20261202-R11] 换群头像也吃本地路径，同样走白名单
        photo_path = _safe_local_path(photo_path)
        if not photo_path:
            raise ValueError("photo_path 不在 download/、data/ 白名单内")
        from telethon.tl.functions.messages import EditChatPhotoRequest
        entity = await client_ops.get_entity(client, chat_id)
        await client_ops.invoke(client, EditChatPhotoRequest(chat_id=entity.id, photo=await client_ops.upload_file(client, photo_path)))
        return {"chat_id": chat_id, "photo_path": photo_path, "updated": True}

    # ===== 跨插件调用 =====
    elif req_type == "create_download":
        from features.gfiles import logic_download
        return logic_download.download_by_link({
            "url": params.get("url"), "aggregate": bool(params.get("aggregate", True)),
            "skip_dup": bool(params.get("skip_dup", False)),
        })

    elif req_type == "promote_start":
        from features.gfiles import logic_promote
        return logic_promote.post_start({"cfg_id": params.get("cfg_id", 0), "filters": params.get("filters"),
                                          "album": params.get("album", 1)})

    elif req_type == "promote_stop":
        from features.gfiles import logic_promote
        return logic_promote.post_stop({"task_id": params.get("task_id")})

    elif req_type == "sc_save":
        # 收藏转发：抓源消息媒体 → 智能发送到收藏夹（引用式，保护频道自动降级下载上传）
        from features.gfiles import sc_command
        src = await client_ops.get_messages(client, int(params["from_chat_id"]), ids=int(params["message_id"]))
        if not src or not src.media:
            raise ValueError("源消息没有媒体内容")
        ok, err, used_download = await sc_command._send_smart(client, [src], params.get("tags_text", ""))
        return {"ok": ok, "err": err, "used_download": used_download}

    elif req_type == "gm_ban":
        entity = await client_ops.get_entity(client, int(params["chat_id"]))
        uid = params["user_id"]
        if not str(uid).lstrip("-").isdigit():
            # 支持 @用户名/用户名 → 解析成数字ID
            u = await client_ops.get_entity(client, uid)
            uid = u.id
        await client_ops.kick_participant(client, entity, int(uid))
        return {"chat_id": params["chat_id"], "user_id": params["user_id"], "banned": True}

    elif req_type == "gm_unban":
        entity = await client_ops.get_entity(client, int(params["chat_id"]))
        await client_ops.edit_permissions(client, entity, int(params["user_id"]), send_messages=True, until_date=None)
        return {"chat_id": params["chat_id"], "user_id": params["user_id"], "unbanned": True}

    elif req_type == "gm_delete":
        chat_id = int(params["chat_id"])
        msg_ids = params.get("msg_ids") or [int(params.get("msg_id", 0))]
        msg_ids = [int(m) for m in msg_ids if m]
        await client_ops.delete_messages(client, chat_id, msg_ids)
        return {"chat_id": chat_id, "msg_ids": msg_ids, "deleted": True}

    elif req_type == "gm_mute":
        minutes = int(params.get("minutes", 60))
        entity = await client_ops.get_entity(client, int(params["chat_id"]))
        await client_ops.edit_permissions(client, entity, int(params["user_id"]),
                                      until_date=datetime.now() + timedelta(minutes=minutes), send_messages=False)
        return {"chat_id": params["chat_id"], "user_id": params["user_id"], "minutes": minutes, "muted": True}

    # ===== 能力扫描（自动读懂整个项目，含新加/临时插件） =====
    elif req_type == "get_project_capabilities":
        from features.devverify import capability_scanner
        return capability_scanner.get_capabilities()

    elif req_type == "scan_capabilities":
        from features.devverify import capability_scanner
        return capability_scanner.scan_capabilities(manager)

    # ===== 下载任务控制（调 downloader 引擎） =====
    elif req_type == "download_stop":
        from features.downloader import mt_downloader
        ok, msg = await mt_downloader._job_controller(manager, int(params["jid"]), "stop")
        return {"ok": ok, "message": msg}

    elif req_type == "download_continue":
        from features.downloader import mt_downloader
        ok, msg = await mt_downloader._job_controller(manager, int(params["jid"]), "continue")
        return {"ok": ok, "message": msg}

    elif req_type == "download_delete":
        from features.downloader import mt_downloader
        ok, msg = await mt_downloader._job_controller(manager, int(params["jid"]), "delete")
        return {"ok": ok, "message": msg}

    # ===== MTProto 登录状态 =====
    elif req_type == "mtproto_status":
        if not manager:
            return {"logged_in": False, "reason": "主进程未就绪"}
        mc = getattr(manager, "mtproto_client", None)
        if mc is None:
            return {"logged_in": False, "reason": "MTProto 客户端不存在"}
        authed, me = False, None
        try:
            # MTProtoClient 用 is_authorized()（内部含连接+授权判断）；get_me 走底层 Telethon client
            authed = bool(await mc.is_authorized())
            if authed:
                me = await client_ops.get_me(mc.client)
        except Exception as e:
            logger.warning("查 MTProto 状态失败: %s", e)
        return {
            "logged_in": authed,
            "me": {"id": getattr(me, "id", None), "name": getattr(me, "first_name", "")} if me else None,
        }

    else:
        raise Exception(f"未知请求类型: {req_type}")


# ===================== on-demand 消费循环（无轮询） =====================

async def consume_requests(manager):
    """on-demand 消费：await 唤醒事件，有请求才处理（无 2 秒轮询）"""
    ensure_table()
    # [FIX-20261024-C-01] 启动时先 set 一次，吃掉历史积压（启动前已写入的 PENDING 请求）
    _wakeup.set()
    while True:
        try:
            # [FIX-20261024-C-01] 5s 超时兜底：AI 可能直接 SQL 写表而不经过 Python 唤醒，
            # 超时后自动重新查一次 PENDING，恢复"写表+唤醒"链路（原 _wakeup 全树无 set 导致永久阻塞）
            await asyncio.wait_for(_wakeup.wait(), timeout=5.0)
        except asyncio.TimeoutError:
            pass
        _wakeup.clear()
        while True:
            row = None
            conn = _get_conn()
            try:
                cur = conn.execute(
                    "SELECT id, type, params FROM devverify_requests WHERE status=? ORDER BY id ASC LIMIT 1",
                    (REQ_PENDING,),
                )
                row = cur.fetchone()
                if row:
                    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                    # [FIX-20261212-R1] 原子领取：UPDATE 带 status=0 条件，抢不到就当没这条
                    ucur = conn.execute(
                        "UPDATE devverify_requests SET status=?, updated_at=? WHERE id=? AND status=?",
                        (REQ_RUNNING, now, row[0], REQ_PENDING),
                    )
                    if ucur.rowcount != 1:
                        row = None
                    else:
                        conn.commit()
            finally:
                conn.close()
            if not row:
                break
            req_id, req_type, params_str = row
            try:
                params = json.loads(params_str) if params_str else {}
                result = await process_request(manager, req_type, params)
                result_json = json.dumps(result, ensure_ascii=False)
                now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                conn = _get_conn()
                try:
                    conn.execute("UPDATE devverify_requests SET status=?, result=?, updated_at=? WHERE id=?",
                                 (REQ_DONE, result_json, now, req_id))
                    conn.commit()
                finally:
                    conn.close()
            except Exception as e:
                logger.error("处理 devverify 请求失败: %s", e, exc_info=True)
                now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                conn = _get_conn()
                try:
                    conn.execute("UPDATE devverify_requests SET status=?, result=?, updated_at=? WHERE id=?",
                                 (REQ_FAILED, str(e), now, req_id))
                    conn.commit()
                finally:
                    conn.close()
