# openbot\features\gm\gm_manager.py
"""
【群管理插件】独立模块 — 自动群管引擎

职责（与 gfiles / admin 完全分离）：
  1. 多群配置管理（web /api/gm/* 写库，bot 侧监听执行）
  2. 自动治理（MTProto events.NewMessage）：
     - 发言权限：白名单可发言 / 仅管理员可发言（违规自动删除）
     - 关键词过滤：命中自动删 / 删+警告 / 删+禁言 / 删+封禁
     - 防刷屏：短时间连续发消息自动删除+禁言
  3. 命令：
     /groupinfo           群深度信息（群里=当前群；私聊=列出已管理群）
     /ban 用户ID [群ID]    群封禁（群里=当前群；私聊=所有已管理群或指定群）
     /unban 用户ID [群ID]  群解封
     /delall 用户ID [群ID] 删除该成员在群内全部消息
     /gm status           查看群管理状态
     /gm on|off [群ID]     启用/停用某群自动管理
     /gm mode all|wl|admin [群ID]  切换发言权限模式
  4. gm_action 请求桥消费（web 成员操作/群设置执行）：走 web_requests 表
     members / del_all / ban / unban / kick / apply_settings

权限：全部命令沿用 core.utils.is_admin（bot 管理员体系）
规则豁免：bot 自己、群管理员/群主（Telegram 常规治理边界）
"""
import asyncio
from core import client_ops
import json
import logging
import os
import time
from collections import deque
from datetime import datetime, timedelta, timezone

from telethon import events, functions, types
from telegram import Update, ChatPermissions
from telegram.ext import ContextTypes, CommandHandler, MessageHandler, filters as tg_filters, BaseHandler, ApplicationHandlerStop
from core.command_registry import register_handler, register_system_handler
from core.utils import is_admin
from core.client_ops import READ_TIMEOUT
from features.gm import gm_db
from core.database import _look_db_conn as look_db_conn  # 公共前台（look.db）

logger = logging.getLogger(__name__)

__MODULE_NAME__ = "群管理"

# [FIX-20261213-GM3] /delall 长任务状态表：user_id -> {"running": bool, "cancel": bool}
#   原来多群串行删除时只发一条"正在删除…"，中途看不到进度、也没法停。
#   现在每删完一个群刷新一次进度，并支持 /delall_stop 置 cancel 标记（每批检查一次）。
# [FIX-20261214-RL2] 状态放 core 侧（core 不热重载）：原来模块级 {} 在 reload 后被换成新空字典，
#   正在跑的删除仍持旧字典继续删，/delall_stop 读新空字典 → 误报"没有正在执行"。
from core.runtime_state import get_state as _get_runtime_state
_DELALL_STATE = _get_runtime_state("gm:delall")

# 管理员缓存（chat_id -> (过期时间, {admin_ids})），避免每条消息都 RPC 查管理员
_admin_cache = {}
_ADMIN_CACHE_TTL = 60

# 防刷屏内存窗口：chat_id -> user_id -> deque([timestamp,...])
_flood_win = {}

# 请求桥状态常量（与 group_browse 一致）
REQ_PENDING = 0
REQ_RUNNING = 1
REQ_DONE = 2
REQ_FAILED = 3


from core.database import _now


# ===================== 管理员判定（缓存） =====================
async def _get_admins(client, chat_id):
    """返回群管理员/群主 ID 集合（缓存 60 秒）"""
    now = time.time()
    c = _admin_cache.get(chat_id)
    if c and c[0] > now:
        return c[1]
    admins = set()
    try:
        from telethon.tl.functions.channels import GetParticipantsRequest
        from telethon.tl.types import ChannelParticipantsAdmins
        result = await asyncio.wait_for(client(GetParticipantsRequest(chat_id, ChannelParticipantsAdmins(), offset=0, limit=200, hash=0)), timeout=READ_TIMEOUT)
        for p in result.users:
            admins.add(p.id)
    except Exception as e:
        logger.warning(f"⚠️ 获取群管理员失败 chat={chat_id}: {e}")
    _admin_cache[chat_id] = (now + _ADMIN_CACHE_TTL, admins)
    return admins


# ===================== 治理动作（MTProto 物理层） =====================
async def _mute_user(client, chat_id, user_id, minutes=60):
    """删除消息外的禁言（限制 send_messages 直到指定时间）——时间必须 UTC，naive 本地时间会被当 UTC 导致时长偏移"""
    try:
        from telethon.tl.functions.channels import EditBannedRequest
        from telethon.tl.types import ChatBannedRights
        until = datetime.now(timezone.utc) + timedelta(minutes=minutes)
        await asyncio.wait_for(client(EditBannedRequest(chat_id, user_id, ChatBannedRights(until_date=until, send_messages=True))), timeout=READ_TIMEOUT)
        return True
    except Exception as e:
        logger.warning(f"⚠️ 禁言失败 chat={chat_id} user={user_id}: {e}")
        return False


async def _ban_user(client, chat_id, user_id):
    """封禁（近似永久）"""
    try:
        from telethon.tl.functions.channels import EditBannedRequest
        from telethon.tl.types import ChatBannedRights
        until = datetime.now(timezone.utc) + timedelta(days=366)
        await asyncio.wait_for(client(EditBannedRequest(chat_id, user_id, ChatBannedRights(until_date=until, view_messages=True))), timeout=READ_TIMEOUT)
        return True
    except Exception as e:
        logger.warning(f"⚠️ 封禁失败 chat={chat_id} user={user_id}: {e}")
        return False


async def _join_chat_by_link(client, link):
    """通过邀请链接/公开链接加入群（用户会话）。返回 (chat_id, name)；失败抛异常"""
    link = link.strip()
    # 私有邀请链接 t.me/+xxx / t.me/joinchat/xxx → ImportChatInviteRequest
    if "/+" in link or "/joinchat/" in link:
        h = link.rstrip("/").split("/")[-1]
        try:
            res = await asyncio.wait_for(client(functions.messages.ImportChatInviteRequest(hash=h)), timeout=READ_TIMEOUT)
        except Exception as e:
            if "already" in str(e).lower() or "MEMBER" in str(e):
                # 已在群里：尝试按公开链接解析实体，强制取最新群名
                ent = await asyncio.wait_for(client_ops.get_entity(client, link), timeout=READ_TIMEOUT)
                if isinstance(ent, types.Channel):
                    cid = int("-100" + str(ent.id))
                else:
                    cid = ent.id
                name = getattr(ent, "title", "") or str(cid)
                return cid, name
            raise
        chats = getattr(res, "chats", None) or []
        if not chats:
            raise RuntimeError("链接无返回群信息")
        c = chats[0]
        if isinstance(c, types.Channel):
            cid = int("-100" + str(c.id))
        else:
            cid = c.id
        # 强制重新获取真实群名，避免接口返回空title
        try:
            ent = await asyncio.wait_for(client_ops.get_entity(client, cid), timeout=READ_TIMEOUT)
            name = getattr(ent, "title", "") or getattr(c, "title", "") or str(cid)
        except Exception:
            name = getattr(c, "title", "") or str(cid)
        return cid, name
    # 公开群/频道 t.me/xxx → get_entity + JoinChannelRequest
    ent = await asyncio.wait_for(client_ops.get_entity(client, link), timeout=READ_TIMEOUT)
    await asyncio.wait_for(client(functions.channels.JoinChannelRequest(ent)), timeout=READ_TIMEOUT)
    if isinstance(ent, types.Channel):
        cid = int("-100" + str(ent.id))
    else:
        cid = ent.id
    # 加入后再取一次最新群名
    try:
        ent2 = await asyncio.wait_for(client_ops.get_entity(client, cid), timeout=READ_TIMEOUT)
        name = getattr(ent2, "title", "") or getattr(ent, "title", "") or str(cid)
    except Exception:
        name = getattr(ent, "title", "") or str(cid)
    return cid, name


# ===================== 自动治理主逻辑（MTProto 监听） =====================
# 双通道去重（用户会话 / bot 会话都可能收到同一条群消息）："chat_id:msg_id" -> 时间戳
_dedup = {}
_DEDUP_TTL = 60


def _dedup_ok(chat_id, msg_id):
    """返回 True 表示这条消息还没被治理过，并登记。治理前调用。"""
    now = time.time()
    key = f"{chat_id}:{msg_id}"
    if key in _dedup:
        return False
    _dedup[key] = now
    if len(_dedup) > 3000:
        for k in [k for k, v in _dedup.items() if now - v > _DEDUP_TTL]:
            _dedup.pop(k, None)
    return True


# ===================== 执行/回复通道分发（按群配置 executor / reply_by） =====================
_MANAGER = None  # register 时注入，供事件函数取 bot / 用户会话
_OWNER_ID = None  # 用户账号（本人）ID 缓存，治理豁免用
# [FIX-20261214-GM5] 原实现永久缓存 me.id：换号/重新登录后仍是旧 UID，
#   会把旧号当"本人"豁免、把新号当普通成员。改为带 TTL + 可显式重置。
_OWNER_ID_AT = 0.0
_OWNER_TTL_SECONDS = int(os.getenv("GM_OWNER_TTL_SECONDS", "600"))


def reset_owner_cache():
    """清空本人 ID 缓存（登录/换号/重载后调用）"""
    global _OWNER_ID, _OWNER_ID_AT
    _OWNER_ID = None
    _OWNER_ID_AT = 0.0


def _get_bot():
    """当前 PTB bot 实例（警告/治理走 Bot API 用）"""
    m = _MANAGER
    if m and getattr(m, "bot_app", None) and m.bot_app.bot:
        return m.bot_app.bot
    return None


def _get_client():
    """当前 Telethon 用户会话 client（用户账号治理用）"""
    m = _MANAGER
    if m and getattr(m, "mtproto_client", None) and m.mtproto_client.client:
        return m.mtproto_client.client
    return None


async def _get_owner_id():
    """用户账号（本人）ID：取用户会话的 me.id，缓存避免重复 RPC（TTL 到期自动刷新）"""
    global _OWNER_ID, _OWNER_ID_AT
    if _OWNER_ID and (time.time() - _OWNER_ID_AT) < _OWNER_TTL_SECONDS:
        return _OWNER_ID
    try:
        client = _get_client()
        if client is None:
            return None
        me = await asyncio.wait_for(client.get_me(), timeout=READ_TIMEOUT)
        if me is not None:
            if _OWNER_ID and me.id != _OWNER_ID:
                logger.info(f"[gm] 本人账号变更 {_OWNER_ID} → {me.id}，豁免缓存已刷新")
            _OWNER_ID = me.id
            _OWNER_ID_AT = time.time()
            return _OWNER_ID
    except Exception:
        pass
    return None


async def _exec_delete(chat_id, msg_id, executor):
    """按执行者删除消息：executor=bot → Bot API；user → 用户会话"""
    if executor == "bot":
        bot = _get_bot()
        if bot is not None:
            try:
                await bot.delete_message(chat_id, msg_id)
                return True
            except Exception as e:
                logger.warning(f"[gm] bot 删除失败 chat={chat_id} msg={msg_id}: {e}")
                return False
    client = _get_client()
    if client is None:
        return False
    try:
        await client_ops.delete_messages(client, chat_id, [msg_id])  # [FIX-20261213-X1] 收口限流预算
        return True
    except Exception as e:
        logger.warning(f"[gm] 用户会话删除失败 chat={chat_id} msg={msg_id}: {e}")
        return False


async def _exec_mute(chat_id, user_id, minutes, executor):
    """按执行者禁言（时间统一 UTC）"""
    if executor == "bot":
        bot = _get_bot()
        if bot is not None:
            try:
                await bot.restrict_chat_member(
                    chat_id, user_id,
                    permissions=ChatPermissions(can_send_messages=False),
                    until_date=datetime.now(timezone.utc) + timedelta(minutes=minutes),
                )
                return True
            except Exception as e:
                logger.warning(f"[gm] bot 禁言失败 chat={chat_id} user={user_id}: {e}")
                return False
    client = _get_client()
    if client is None:
        return False
    return await _mute_user(client, chat_id, user_id, minutes)


async def _exec_ban(chat_id, user_id, executor):
    """按执行者封禁"""
    if executor == "bot":
        bot = _get_bot()
        if bot is not None:
            try:
                await bot.ban_chat_member(chat_id, user_id)
                return True
            except Exception as e:
                logger.warning(f"[gm] bot 封禁失败 chat={chat_id} user={user_id}: {e}")
                return False
    client = _get_client()
    if client is None:
        return False
    return await _ban_user(client, chat_id, user_id)


async def _send_reply(chat_id, text, reply_by):
    """按回复者发送提示/警告消息：reply_by=bot → Bot API（默认）；user → 用户会话"""
    if reply_by == "user":
        client = _get_client()
        if client is not None:
            try:
                await client_ops.send_message(client, chat_id, text)
                return True
            except Exception:
                pass
    bot = _get_bot()
    if bot is not None:
        try:
            await bot.send_message(chat_id, text)
            return True
        except Exception as e:
            logger.warning(f"[gm] bot 发送提示失败 chat={chat_id}: {e}")
            return False
    return False


# ===================== 自动治理：用户会话通道（Telethon 监听） =====================
async def gm_on_new_message(event):
    """群内新消息 → 按该群配置执行治理"""
    try:
        if not event.is_group:
            return
        chat_id = event.chat_id
        cfg = gm_db.get_group(chat_id)
        if cfg:
            logger.debug(f"[gm] 收到群消息 chat={chat_id} out={event.out} sender={event.sender_id} cfg=命中")
        # 未配置群：静默跳过（不打日志，避免多群活跃时日志刷屏）
        if not cfg or not cfg.get("enabled"):
            return
        # 豁免 bot 自己
        if event.out:
            logger.info(f"[gm] 跳过：自己发出的消息 chat={chat_id} sender={event.sender_id}")
            return
        msg = event.message
        if not msg or getattr(msg, 'action', None):
            return  # 跳过服务消息（入群/退群/改标题等）
        user_id = event.sender_id
        if not user_id:
            return
        sender = event.sender
        user_name = (getattr(sender, "first_name", "") or "") + ((" " + sender.last_name) if getattr(sender, "last_name", None) else "")
        client = event.client
        chat_name = cfg.get("name") or getattr(event.chat, "title", "") or ""

        # 豁免 bot 自己（bot API 发送的消息也会出现在用户会话事件里）
        bot = _get_bot()
        if bot is not None and user_id == bot.id:
            logger.info(f"[gm] 跳过：bot 自己发的消息 chat={chat_id}")
            return
        # 豁免用户账号本人（event.out 已覆盖自己账号发出，这里兜底一次）
        if user_id == await _get_owner_id():
            logger.info(f"[gm] 跳过：用户账号本人 chat={chat_id}")
            return

        # 豁免管理员/群主
        admins = await _get_admins(client, chat_id)
        is_admin_user = user_id in admins
        # [FIX-20261024-D-02] 降为 debug，避免活跃群刷屏（原 INFO 每条都打 admins 列表）
        logger.debug(f"[gm] chat={chat_id} sender={user_id} 是管理员={is_admin_user}")
        if is_admin_user:
            logger.debug(f"[gm] 跳过：发送者是管理员/群主 chat={chat_id} sender={user_id}")
            return

        # [FIX-20261201-D] 顺序 bug 修复：text/executor/reply_by 原本在本段之后（关键词过滤前）
        #   才赋值，导致发言权限分支引用未赋值变量抛 NameError，被最外层 except 吞掉 →
        #   消息不删、用户无提示、日志只有一行 warning（功能静默失效）。统一提前赋值。
        text = (msg.text or msg.caption or "").strip()
        executor = cfg.get("executor") or "user"
        reply_by = cfg.get("reply_by") or "bot"

        # [FIX-20261201-D] 防重提前到治理动作之前：两条通道（用户账号 / bot）同时监听同一群时，
        #   先到先处理，避免"同一条消息被删两次 + 警告发两遍"。
        if not _dedup_ok(chat_id, msg.id):
            return

        # [FIX-20261024-D-02] 发言权限落地：mode=='admin' 且非管理员 → 删除发言；
        #   mode=='wl' 且不在白名单 → 删除发言。与关键词过滤/防刷屏逻辑共存。
        _mode = cfg.get("mode") or ""
        _wl = set(cfg.get("whitelist") or [])
        if _mode == "admin" and not is_admin_user:
            if await _exec_delete(chat_id, msg.id, executor or "user"):
                gm_db.add_log(chat_id, chat_name, user_id, user_name, text, "仅管理员可发言", "删除消息", "✅ 成功")
                await _send_reply(chat_id, "本群仅管理员可发言", reply_by or "bot")
            return
        if _mode == "wl" and user_id not in _wl:
            if await _exec_delete(chat_id, msg.id, executor or "user"):
                gm_db.add_log(chat_id, chat_name, user_id, user_name, text, "不在白名单", "删除消息", "✅ 成功")
                await _send_reply(chat_id, "你不在本群发言白名单中", reply_by or "bot")
            return

        acted = False   # [FIX-20261201-D] text/executor/reply_by 已在发言权限判断前统一赋值


        # ② 关键词过滤
        if cfg.get("kw_enabled") and not acted:
            kws = [str(k) for k in (cfg.get("kw") or []) if str(k)]
            hit = next((k for k in kws if k and k in text), None)
            if hit:
                action = cfg.get("kw_action") or "del"
                act_label = {"del": "删除消息", "warn": "删除+警告", "mute": "删除+禁言", "ban": "删除+封禁"}.get(action, "删除消息")
                if await _exec_delete(chat_id, msg.id, executor):
                    if action == "mute":
                        await _exec_mute(chat_id, user_id, 60, executor)
                    elif action == "ban":
                        await _exec_ban(chat_id, user_id, executor)
                    _times = gm_db.add_log(chat_id, chat_name, user_id, user_name, text, f"关键词[{hit}]", act_label, "✅ 成功")
                    if action == "warn":
                        await _send_reply(chat_id, f"你发送的内容违反群规（第{_times}次）", reply_by)
                    acted = True

        # ③ 防刷屏
        if cfg.get("flood_enabled") and not acted and text:
            n = int(cfg.get("flood_n") or 5)
            m = int(cfg.get("flood_m") or 10)
            t = int(cfg.get("flood_t") or 30)
            now = time.time()
            win = _flood_win.setdefault(chat_id, {}).setdefault(user_id, deque())
            win.append(now)
            while win and now - win[0] > m:
                win.popleft()
            if len(win) >= n:
                win.clear()
                if await _exec_delete(chat_id, msg.id, executor):
                    await _exec_mute(chat_id, user_id, t, executor)
                    _times = gm_db.add_log(chat_id, chat_name, user_id, user_name, f"（{m}秒内连发{n}条）", "防刷屏", f"删除+警告+禁言{t}分", "✅ 成功")
                    await _send_reply(chat_id, f"你发送的内容违反群规（第{_times}次）", reply_by)
                    acted = True
    except Exception as e:
        logger.warning(f"⚠️ 群自动管理异常: {e}")


# ===================== bot 通道自动治理（Bot API 监听，bot 是管理员即可） =====================
async def gm_on_bot_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """bot 账号监听群消息 → 按该群配置执行治理（动作走 Bot API）
    适用场景：用户只把 bot 设为管理员的群（用户账号不在群里，MTProto 监听收不到）"""
    try:
        msg = update.effective_message
        chat = update.effective_chat
        if not msg or not chat:
            return
        if chat.type not in ("group", "supergroup"):
            return
        chat_id = chat.id
        cfg = gm_db.get_group(chat_id)
        logger.debug(f"[gm-bot] 收到群消息 chat={chat_id} sender={msg.from_user.id if msg.from_user else None}")
        if not cfg or not cfg.get("enabled"):
            return
        if getattr(msg, 'action', None):
            return  # 跳过服务消息（入群/退群/改标题等）
        sender = msg.from_user
        if not sender:
            return
        user_id = sender.id
        if user_id == context.bot.id:
            return  # bot 自己
        if user_id == await _get_owner_id():
            return  # 用户账号本人
        if (msg.text or msg.caption or "").startswith("/"):
            return  # 命令消息不治理（含媒体配文）
        user_name = (sender.first_name or "") + ((" " + sender.last_name) if sender.last_name else "")
        chat_name = cfg.get("name") or chat.title or ""

        # 豁免管理员/群主（bot API 查成员状态）
        try:
            member = await context.bot.get_chat_member(chat_id, user_id)
            is_admin_user = member.status in ("administrator", "creator")
            if is_admin_user:
                logger.debug(f"[gm-bot] 跳过：发送者是管理员/群主 chat={chat_id} sender={user_id}")
                return
        except Exception as e:
            logger.warning(f"[gm-bot] 查询成员失败 chat={chat_id} user={user_id}: {e}")
            return

        # [FIX-20261201-D] 顺序 bug 修复（bot 通道，与用户通道同源问题）：
        #   text/executor/reply_by 原本在本段之后才赋值 → 发言权限分支 NameError 被吞。
        text = (msg.text or msg.caption or "").strip()
        executor = cfg.get("executor") or "user"
        reply_by = cfg.get("reply_by") or "bot"

        # [FIX-20261201-D] 防重提前到治理动作之前（同用户通道）：两通道同时监听同一群时先到先处理，
        #   避免同一条消息被删两次、警告发两遍。
        if not _dedup_ok(chat_id, msg.id):
            return

        # [FIX-20261024-D-02] 发言权限落地（bot 通道）：mode=='admin' 非管理员删发言；
        #   mode=='wl' 不在白名单删发言。
        _mode = cfg.get("mode") or ""
        _wl = set(cfg.get("whitelist") or [])
        if _mode == "admin":
            if await _exec_delete(chat_id, msg.id, cfg.get("executor") or "user"):
                gm_db.add_log(chat_id, chat_name, user_id, user_name, text, "仅管理员可发言", "删除消息", "✅ 成功")
                await _send_reply(chat_id, "本群仅管理员可发言", cfg.get("reply_by") or "bot")
            return
        if _mode == "wl" and user_id not in _wl:
            if await _exec_delete(chat_id, msg.id, cfg.get("executor") or "user"):
                gm_db.add_log(chat_id, chat_name, user_id, user_name, text, "不在白名单", "删除消息", "✅ 成功")
                await _send_reply(chat_id, "你不在本群发言白名单中", cfg.get("reply_by") or "bot")
            return

        acted = False   # [FIX-20261201-D] text/executor/reply_by 已在发言权限判断前统一赋值


        # ② 关键词过滤
        if cfg.get("kw_enabled") and not acted:
            kws = [str(k) for k in (cfg.get("kw") or []) if str(k)]
            hit = next((k for k in kws if k and k in text), None)
            if hit:
                action = cfg.get("kw_action") or "del"
                act_label = {"del": "删除消息", "warn": "删除+警告", "mute": "删除+禁言", "ban": "删除+封禁"}.get(action, "删除消息")
                if await _exec_delete(chat_id, msg.id, executor):
                    if action == "mute":
                        await _exec_mute(chat_id, user_id, 60, executor)
                    elif action == "ban":
                        await _exec_ban(chat_id, user_id, executor)
                    _times = gm_db.add_log(chat_id, chat_name, user_id, user_name, text, f"关键词[{hit}]", act_label, "✅ 成功")
                    if action == "warn":
                        await _send_reply(chat_id, f"你发送的内容违反群规（第{_times}次）", reply_by)
                    acted = True

        # ③ 防刷屏
        if cfg.get("flood_enabled") and not acted and text:
            n = int(cfg.get("flood_n") or 5)
            m = int(cfg.get("flood_m") or 10)
            t = int(cfg.get("flood_t") or 30)
            now = time.time()
            win = _flood_win.setdefault(chat_id, {}).setdefault(user_id, deque())
            win.append(now)
            while win and now - win[0] > m:
                win.popleft()
            if len(win) >= n:
                win.clear()
                if await _exec_delete(chat_id, msg.id, executor):
                    await _exec_mute(chat_id, user_id, t, executor)
                    _times = gm_db.add_log(chat_id, chat_name, user_id, user_name, f"（{m}秒内连发{n}条）", "防刷屏", f"删除+警告+禁言{t}分", "✅ 成功")
                    await _send_reply(chat_id, f"你发送的内容违反群规（第{_times}次）", reply_by)
                    acted = True
    except Exception as e:
        logger.warning(f"⚠️ bot 群自动管理异常: {e}")


# ===================== 命令：/groupinfo =====================
async def handle_groupinfo(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """群深度信息：群里=当前群；私聊=已管理群清单"""
    manager = getattr(handle_groupinfo, "manager", None) or context.bot_data.get('manager')
    if not is_admin(update.effective_user.id, manager.config):
        return
    chat_type = update.effective_chat.type
    if chat_type in ("group", "supergroup"):
        # 群里：查询当前群深度信息
        status_msg = await update.message.reply_text("🔍 正在通过 MTProto 抓取深度数据...")
        try:
            if not manager.mtproto_client or not manager.mtproto_client.client:
                await status_msg.edit_text("❌ MTProto 引擎未就绪")
                return
            client = manager.mtproto_client.client
            if not await manager.mtproto_client.ensure_ready():
                await status_msg.edit_text("❌ MTProto 未就绪（未登录或连接失败），请先 /mtlogin 或检查代理配置。")
                return
            from telethon.tl.functions.channels import GetFullChannelRequest
            full = await asyncio.wait_for(client(GetFullChannelRequest(update.effective_chat.id)), timeout=READ_TIMEOUT)
            title = full.chats[0].title
            count = full.full_chat.participants_count
            # ★ [FIX-20261213-B4] online_count 在普通群里不存在（属性为 None），
            #   原实现直接 f"{online}" 会打印 "None"。有值才显示，没有就不显示这一行。
            online = getattr(full.full_chat, 'online_count', None)
            online_line = f"🌐 在线人数: `{online}`\n" if isinstance(online, int) and online >= 0 else ""
            cfg = gm_db.get_group(update.effective_chat.id)
            gm_txt = ("已配置·" + {"all": "全员可发言", "wl": "白名单可发言", "admin": "仅管理员可发言"}.get(cfg.get("mode"), "?") + "·" + ("开启" if cfg.get("enabled") else "停用")) if cfg else "未配置群管理"
            await status_msg.edit_text(
                f"📊 **群组信息统计**\n━━━━━━━━━━━━━━\n"
                f"🏷️ 群组名称: `{title}`\n"
                f"👥 成员总数: `{count}`\n"
                f"{online_line}"
                f"🆔 内部 ID: `{update.effective_chat.id}`\n"
                f"⚙️ 群管理: {gm_txt}",
                parse_mode="Markdown")
        except Exception as e:
            logger.error(f"MTProto 抓取失败: {e}")
            await status_msg.edit_text(f"❌ MTProto 解析失败: {str(e)}")
    else:
        # 私聊：列出已管理群
        groups = gm_db.get_all_groups()
        if not groups:
            await update.message.reply_text("📭 还没有配置管理的群。请在 Web 面板 → 群管理（http://127.0.0.1:7777/qungl）中添加。")
            return
        lines = [f"📋 **群管理配置**（{len(groups)} 个群）", "━━━━━━━━━━━━━━"]
        for g in groups:
            st = "✅ 启用" if g.get("enabled") else "⏸ 停用"
            mode_txt = {"all": "全员", "wl": "白名单", "admin": "仅管理员"}.get(g.get("mode"), "?")
            lines.append(f"• {g.get('name') or g.get('chat_id')} `{g.get('chat_id')}` {st} | {mode_txt}可发言")
        lines.append("━━━━━━━━━━━━━━\n💡 私聊封禁: /ban 用户ID [群ID]；删除消息: /delall 用户ID [群ID]")
        await update.message.reply_text("\n".join(lines), parse_mode="Markdown")


# ===================== 命令：/ban /unban（群封禁/解封） =====================
def _resolve_target_chats(update, args):
    """解析目标群列表：群里=当前群；私聊=全部已管理群或指定群ID"""
    chat_type = update.effective_chat.type
    if chat_type in ("group", "supergroup"):
        return [update.effective_chat.id], []
    # 私聊：第二参数可为群ID
    if len(args) >= 2 and str(args[1]).lstrip("-").isdigit():
        return [int(args[1])], []
    groups = gm_db.get_all_groups()
    enabled = [g["chat_id"] for g in groups if g.get("enabled")]
    return enabled, [g["chat_id"] for g in groups if not g.get("enabled")]


async def handle_ban(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/ban 用户ID [群ID] - 群封禁"""
    manager = getattr(handle_ban, "manager", None) or context.bot_data.get('manager')
    if not is_admin(update.effective_user.id, manager.config):
        return
    if not context.args:
        await update.message.reply_text("💡 用法：/ban 用户ID [群ID]\n群里=当前群；私聊=全部已管理群（可指定群ID）")
        return
    try:
        target_id = int(context.args[0])
    except ValueError:
        await update.message.reply_text("⚠️ 用户ID 必须是纯数字")
        return
    chats, disabled = _resolve_target_chats(update, context.args)
    if not chats:
        await update.message.reply_text("⚠️ 没有已启用的管理群。请先在面板配置群管理，或用 /ban 用户ID 群ID 指定")
        return
    ok, fail = [], []
    for cid in chats:
        try:
            await context.bot.ban_chat_member(chat_id=cid, user_id=target_id)
            ok.append(str(cid))
        except Exception as e:
            fail.append(f"{cid}({e})")
    if disabled:
        msg_tail = f"\n⏸ 跳过未启用群: {', '.join(str(x) for x in disabled)}"
    else:
        msg_tail = ""
    # ★ [FIX-20261213-B3] 原来 0 成功也写"已封禁用户"，误导用户以为封成功。
    #   按实际结果选标题，失败时附上失败原因（通常是被封者不在群内或 bot 无封禁权限）。
    if ok:
        head = f"🚫 已封禁用户 `{target_id}`"
        if fail:
            head += "（部分群失败）"
    else:
        head = f"❌ 未能封禁用户 `{target_id}`"
        if not fail:
            head = f"⚠️ 未执行封禁：没有可用群"
    fail_detail = ("\n失败原因: " + "; ".join(fail[:3])) if fail else ""
    await update.message.reply_text(
        f"{head}\n✅ 成功: {len(ok)} 个群\n❌ 失败: {len(fail)} 个" + msg_tail + fail_detail,
        parse_mode="Markdown")
    logger.info(f"管理员 {update.effective_user.id} 封禁 {target_id} 于 {len(ok)} 个群")


async def handle_unban(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/unban 用户ID [群ID] - 群解封"""
    manager = getattr(handle_unban, "manager", None) or context.bot_data.get('manager')
    if not is_admin(update.effective_user.id, manager.config):
        return
    if not context.args:
        await update.message.reply_text("💡 用法：/unban 用户ID [群ID]")
        return
    try:
        target_id = int(context.args[0])
    except ValueError:
        await update.message.reply_text("⚠️ 用户ID 必须是纯数字")
        return
    chats, disabled = _resolve_target_chats(update, context.args)
    if not chats:
        await update.message.reply_text("⚠️ 没有已启用的管理群")
        return
    ok, fail = [], []
    for cid in chats:
        try:
            await context.bot.unban_chat_member(chat_id=cid, user_id=target_id)
            ok.append(str(cid))
        except Exception as e:
            fail.append(f"{cid}({e})")
    if disabled:
        msg_tail = f"\n⏸ 跳过未启用群: {', '.join(str(x) for x in disabled)}"
    else:
        msg_tail = ""
    head = f"✅ 已解封用户 `{target_id}`" if ok else f"❌ 未能解封用户 `{target_id}`"
    await update.message.reply_text(
        f"{head}\n✅ 成功: {len(ok)} 个群\n❌ 失败: {len(fail)} 个" + msg_tail,
        parse_mode="Markdown")


# ===================== 命令：/delall（删除成员全部消息） =====================
async def handle_delall(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/delall 用户ID [群ID] - 删除该成员在群内全部历史消息"""
    manager = getattr(handle_delall, "manager", None) or context.bot_data.get('manager')
    if not is_admin(update.effective_user.id, manager.config):
        return
    if not context.args:
        await update.message.reply_text("💡 用法：/delall 用户ID [群ID]\n删除该成员在群内全部历史消息")
        return
    try:
        target_id = int(context.args[0])
    except ValueError:
        await update.message.reply_text("⚠️ 用户ID 必须是纯数字")
        return
    chats, _disabled = _resolve_target_chats(update, context.args)
    if not chats:
        await update.message.reply_text("⚠️ 没有已启用的管理群")
        return
    if not manager.mtproto_client or not manager.mtproto_client.client:
        await update.message.reply_text("❌ MTProto 引擎未就绪")
        return
    if not await manager.mtproto_client.ensure_ready():
        await update.message.reply_text("❌ MTProto 未就绪（未登录或连接失败）")
        return
    client = manager.mtproto_client.client
    status = await update.message.reply_text(f"🔍 正在删除用户 {target_id} 的群消息（{len(chats)} 个群）...")
    # [FIX-20261213-GM3] 登记本次删除的状态，供进度刷新与 /delall_stop 取消使用
    _key = update.effective_user.id
    _state = {"running": True, "cancel": False}
    _DELALL_STATE[_key] = _state

    total = 0
    failed = 0
    truncated = 0
    cancelled = False
    delall_limit = 2000
    for _gi, cid in enumerate(chats, 1):
        try:
            cnt = 0
            seen = 0
            batch = []
            async for m in client.iter_messages(cid, from_user=target_id, limit=delall_limit):
                if _state["cancel"]:
                    cancelled = True
                    break
                seen += 1
                batch.append(m.id)
                if len(batch) >= 100:
                    # [FIX-20261213-GM2] 批量删除改走 client_ops：吃限流预算（原来裸调会被限流打死）
                    await client_ops.delete_messages(client, cid, batch)
                    cnt += len(batch)
                    total += len(batch)
                    batch = []
                    try:
                        await status.edit_text(
                            f"🗑️ 删除中 {_gi}/{len(chats)} 个群｜已删 {total} 条\n"
                            f"发送 /delall_stop 可随时停止", parse_mode="Markdown")
                    except Exception:
                        pass
            if batch and not _state["cancel"]:
                await client_ops.delete_messages(client, cid, batch)
                cnt += len(batch)
                total += len(batch)
            # [FIX-20261213-GM1] 撞到上限就记"被截断"，不再谎报"已删除全部"
            if seen >= delall_limit:
                truncated += 1
            if _state["cancel"]:
                cancelled = True
                break
        except Exception as e:
            failed += 1
            # [FIX-20261213-GM2] 撞 FloodWait 不硬打下一个群：记全局冷却并等
            if "flood" in type(e).__name__.lower():
                sec = min(int(getattr(e, "seconds", 5) or 5), 30)
                try:
                    from core import client_gate
                    client_gate.note_flood(sec)
                except Exception:
                    pass
                await asyncio.sleep(sec)
            logger.warning(f"⚠️ delall 失败 chat={cid}: {e}")
    _state["running"] = False
    # [FIX-20261214-RL2] 只摘自己那一份：避免旧任务收尾时把新任务的登记删掉
    if _DELALL_STATE.get(_key) is _state:
        _DELALL_STATE.pop(_key, None)
    tail = ""
    if cancelled:
        tail += "\n⏹ 已被 /delall_stop 停止，剩余群未处理"
    if failed:
        tail += f"\n⚠️ 失败 {failed} 个群（权限不足或撞限流）"
    if truncated:
        tail += f"\n⚠️ 其中 {truncated} 个群只处理了最近 {delall_limit} 条，更早的历史消息未动"
    await status.edit_text(f"🗑️ 已删除用户 `{target_id}` 的消息：共 {total} 条（{len(chats)} 个群）" + tail, parse_mode="Markdown")


# [FIX-20261213-GM3] /delall 的停止入口：只置标记，由删除循环每批自查后退出
async def handle_delall_stop(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/delall_stop - 停止正在执行的 /delall"""
    manager = getattr(handle_delall_stop, "manager", None) or context.bot_data.get('manager')
    if not is_admin(update.effective_user.id, manager.config):
        return
    st = _DELALL_STATE.get(update.effective_user.id)
    if not st or not st.get("running"):
        return await update.message.reply_text("📭 当前没有正在执行的 /delall")
    st["cancel"] = True
    await update.message.reply_text("⏹ 已收到停止请求，正在结束当前批次…")


# ===================== 命令：/gm 群管理状态与开关 =====================
async def handle_gm(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/gm status | on | off | mode all|wl|admin [群ID] - 群管理控制"""
    manager = getattr(handle_gm, "manager", None) or context.bot_data.get('manager')
    if not is_admin(update.effective_user.id, manager.config):
        return
    args = context.args or []
    sub = args[0].lower() if args else "status"
    chat_type = update.effective_chat.type

    def _cur_chat():
        return update.effective_chat.id if chat_type in ("group", "supergroup") else None

    if sub == "status":
        groups = gm_db.get_all_groups()
        if not groups:
            await update.message.reply_text("📭 还没有配置管理的群。请在 Web 面板 → 群管理（http://127.0.0.1:7777/qungl）中添加。")
            return
        lines = [f"📋 **群管理状态**（{len(groups)} 个群）", "━━━━━━━━━━━━━━"]
        for g in groups:
            st = "✅ 启用" if g.get("enabled") else "⏸ 停用"
            mode_txt = {"all": "全员可发言", "wl": "白名单可发言", "admin": "仅管理员可发言"}.get(g.get("mode"), "?")
            kw_txt = f"关键词{len(g.get('kw') or [])}个" if g.get("kw_enabled") else "无关键词"
            lines.append(f"• {g.get('name') or g.get('chat_id')} `{g.get('chat_id')}` {st} | {mode_txt} | {kw_txt}")
        await update.message.reply_text("\n".join(lines), parse_mode="Markdown")
        return

    if sub in ("on", "off"):
        cid = int(args[1]) if len(args) >= 2 and str(args[1]).lstrip("-").isdigit() else _cur_chat()
        if not cid:
            await update.message.reply_text("💡 请在群中使用，或指定群ID：/gm on 群ID")
            return
        cfg = gm_db.get_group(cid)
        if not cfg:
            await update.message.reply_text(f"⚠️ 群 `{cid}` 未配置群管理，请先在面板添加", parse_mode="Markdown")
            return
        cfg["enabled"] = 1 if sub == "on" else 0
        gm_db.save_group(cfg)
        await update.message.reply_text(f"{'✅ 已启用' if sub == 'on' else '⏸ 已停用'} 群 `{cid}` 的自动管理", parse_mode="Markdown")
        return

    if sub == "mode":
        if len(args) < 2:
            await update.message.reply_text("💡 用法：/gm mode all|wl|admin [群ID]")
            return
        mode = args[1].lower()
        if mode not in ("all", "wl", "admin"):
            await update.message.reply_text("⚠️ 模式必须是 all / wl / admin")
            return
        cid = int(args[2]) if len(args) >= 3 and str(args[2]).lstrip("-").isdigit() else _cur_chat()
        if not cid:
            await update.message.reply_text("💡 请在群中使用，或指定群ID：/gm mode wl 群ID")
            return
        cfg = gm_db.get_group(cid)
        if not cfg:
            await update.message.reply_text(f"⚠️ 群 `{cid}` 未配置群管理，请先在面板添加", parse_mode="Markdown")
            return
        cfg["mode"] = mode
        gm_db.save_group(cfg)
        mode_txt = {"all": "全员可发言", "wl": "白名单可发言", "admin": "仅管理员可发言"}[mode]
        await update.message.reply_text(f"✅ 群 `{cid}` 发言模式已切换为：{mode_txt}", parse_mode="Markdown")
        return

    await update.message.reply_text("💡 用法：/gm status | on | off | mode all|wl|admin [群ID]")


# ===================== Bot 所在群探测 =====================
def _bot_user_id(manager):
    """从 BOT_TOKEN 解析 bot 用户 id（token 格式: 123456:xxxx）"""
    try:
        token = str(manager.config.get("BOT_TOKEN") or "")
        if ":" in token:
            return int(token.split(":")[0])
    except (TypeError, ValueError):
        pass
    return None


async def _bot_chat_perm(client, chat_id, bot_user_id):
    """用用户会话查 bot 在群内的权限：返回 (perm, rights_str)。perm: admin/member/restricted/unknown"""
    # 小群（basic group，id 为正数）无 per-participant 权限查询，统一按成员处理
    if chat_id > 0:
        return "member", "小群（无独立 bot 权限查询）"
    try:
        res = await asyncio.wait_for(client(functions.channels.GetParticipantRequest(channel=chat_id, participant=bot_user_id)), timeout=READ_TIMEOUT)
        part = res.participant
        if isinstance(part, types.ChannelParticipantCreator):
            return "admin", "创建者（全部权限）"
        if isinstance(part, types.ChannelParticipantAdmin):
            r = getattr(part, "admin_rights", None)
            if r is None:
                r = getattr(part, "rights", None)
            bits = []
            if r and getattr(r, "delete_messages", False): bits.append("删消息")
            if r and getattr(r, "restrict_users", False): bits.append("禁言")
            if r and getattr(r, "ban_users", False): bits.append("封禁")
            if r and getattr(r, "pin_messages", False): bits.append("置顶")
            if r and getattr(r, "change_info", False): bits.append("改群信息")
            if r and getattr(r, "invite_users", False): bits.append("邀请成员")
            if r and getattr(r, "post_messages", False): bits.append("发布消息")
            if r and getattr(r, "manage_call", False): bits.append("管理通话")
            return "admin", (" / ".join(bits) if bits else "管理员（无额外权限）")
        if isinstance(part, types.ChatParticipantAdmin):
            return "admin", "管理员"
        if isinstance(part, types.ChannelParticipantBanned):
            return "restricted", ""
        return "member", ""
    except Exception as e:
        return "unknown", f"err:{type(e).__name__}:{str(e)[:80]}"


# ===================== gm_action 请求桥（web 成员操作/群设置执行） =====================
def _add_gm_request(action, chat_id, **extra):
    """web → bot 写入 gm_action 请求（复用 look.db 的 web_requests 表）"""
    try:
        conn = look_db_conn()
        try:
            now = _now()
            payload = json.dumps({"action": action, **extra}, ensure_ascii=False)
            cur = conn.execute(
                "INSERT INTO web_requests (type, chat_id, chat_name, payload, status, created_at, updated_at) "
                "VALUES ('gm_action', ?, '', ?, 0, ?, ?)",
                (chat_id or 0, payload, now, now),
            )
            conn.commit()
            # 架构重构：写请求后立即触发执行（非轮询）
            try:
                from core.context import trigger as _core_trigger
                _core_trigger()
            except Exception:
                pass
            return cur.lastrowid
        finally:
            conn.close()
    except Exception as e:
        logger.error(f"❌ 写入 gm_action 请求失败: {e}")
        return 0


def _update_req(req_id, status, result=""):
    try:
        conn = look_db_conn()
        try:
            conn.execute("UPDATE web_requests SET status=?, result=?, updated_at=? WHERE id=?",
                         (status, result, _now(), req_id))
            conn.commit()
        finally:
            conn.close()
    except Exception:
        pass


async def _process_gm_action(manager, req_id, payload, chat_id):
    """消费一条 gm_action 请求"""
    try:
        action = payload.get("action")
        if action not in ("bot_chats", "sync_cmds"):
            client = manager.mtproto_client.client
            if not await manager.mtproto_client.ensure_ready():
                _update_req(req_id, REQ_FAILED, "MTProto 未就绪")
                return
        if action == "set_bot_name":
            # 设置机器人显示名称（Bot API setMyName）
            name = str(payload.get("name") or "").strip()
            if not name:
                _update_req(req_id, REQ_FAILED, "缺少名称")
                return
            try:
                bot = _get_bot()
                if bot is None:
                    _update_req(req_id, REQ_FAILED, "bot 未就绪")
                    return
                await bot.set_my_name(name)
                _update_req(req_id, REQ_DONE, f"机器人名称已改为「{name}」")
            except Exception as e:
                _update_req(req_id, REQ_FAILED, f"设置失败: {e}")
        elif action == "set_user_name":
            # 设置用户账号（本人）显示名称（用户会话 UpdateProfile）
            name = str(payload.get("name") or "").strip()
            if not name:
                _update_req(req_id, REQ_FAILED, "缺少名称")
                return
            client = manager.mtproto_client.client
            if not await manager.mtproto_client.ensure_ready():
                _update_req(req_id, REQ_FAILED, "MTProto 未就绪")
                return
            try:
                from telethon.tl.functions.account import UpdateProfileRequest
                # 只改 first_name；last_name 保留原值
                me = await asyncio.wait_for(client.get_me(), timeout=READ_TIMEOUT)
                last_name = getattr(me, "last_name", None) or ""
                await asyncio.wait_for(client(UpdateProfileRequest(first_name=name, last_name=last_name)), timeout=READ_TIMEOUT)
                _update_req(req_id, REQ_DONE, f"用户账号名称已改为「{name}」")
            except Exception as e:
                _update_req(req_id, REQ_FAILED, f"设置失败: {e}")
        elif action == "join_chat":
            # 通过邀请链接/公开链接加入群，成功后自动加入管理
            link = str(payload.get("link") or "").strip()
            if not link:
                _update_req(req_id, REQ_FAILED, "缺少邀请链接")
                return
            client = manager.mtproto_client.client
            if not await manager.mtproto_client.ensure_ready():
                _update_req(req_id, REQ_FAILED, "MTProto 未就绪")
                return
            try:
                chat_id, ent_name = await _join_chat_by_link(client, link)
                if gm_db.get_group(chat_id):
                    _update_req(req_id, REQ_DONE, json.dumps({"chat_id": chat_id, "name": ent_name or str(chat_id), "already": True}, ensure_ascii=False))
                    return
                cfg = {
                    "chat_id": chat_id,
                    "name": ent_name or str(chat_id),
                    "enabled": 1,
                    "mode": "all",
                    "whitelist": [], "kw": [], "kw_action": "del",
                    "flood_enabled": 0, "flood_n": 5, "flood_m": 10, "flood_t": 30,
                    "no_forwards": 0, "slow_enabled": 0, "slow_sec": 10,
                    "perms": {}, "set_title": "", "set_desc": "",
                }
                gm_db.save_group(cfg)
                _update_req(req_id, REQ_DONE, json.dumps({"chat_id": chat_id, "name": ent_name or str(chat_id)}, ensure_ascii=False))
            except Exception as e:
                _update_req(req_id, REQ_FAILED, f"加入失败: {e}")
        elif action == "sync_cmds":
            # 群命令白名单变更 → 更新内存缓存 + 同步该群命令菜单（Chat scope）
            cmds = payload.get("cmds") or []
            try:
                _CMD_CACHE[int(chat_id)] = [str(c).lower() for c in cmds]
            except Exception:
                pass
            try:
                from core.command_registry import sync_group_cmds
                await sync_group_cmds(manager.bot_app, chat_id, cmds)
                _update_req(req_id, REQ_DONE, f"群命令菜单已同步（{len(cmds)} 条）")
            except Exception as e:
                _update_req(req_id, REQ_FAILED, f"同步失败: {e}")
        elif action == "bot_chats":
            # 枚举 bot 所在群 + 权限
            # 注意：bot 账号不能调 GetDialogs（Telegram 限制），改用 GetCommonChats——
            # 用用户会话查「用户与 bot 的共同群」= bot 所在的群（且用户也在，可操作）
            client = manager.mtproto_client.client
            if not await manager.mtproto_client.ensure_ready():
                _update_req(req_id, REQ_FAILED, "MTProto 未就绪")
                return
            bot_user_id = _bot_user_id(manager)
            if bot_user_id is None:
                _update_req(req_id, REQ_FAILED, "BOT_TOKEN 缺失或格式错误")
                return
            chats = []
            try:
                res = await asyncio.wait_for(client(functions.messages.GetCommonChatsRequest(user_id=bot_user_id, max_id=0, limit=100)), timeout=READ_TIMEOUT)
                for chat in res.chats:
                    # 只列群（小群/超级群），不含广播频道；id 规范化为带 -100 前缀
                    if isinstance(chat, types.Channel):
                        if not (chat.megagroup or chat.gigagroup):
                            continue
                        chat_id = int("-100" + str(chat.id))
                    elif isinstance(chat, types.Chat):
                        chat_id = chat.id
                    else:
                        continue
                    perm, rights = await _bot_chat_perm(client, chat_id, bot_user_id)
                    chats.append({"chat_id": chat_id, "name": chat.title or str(chat_id), "perm": perm, "rights": rights})
            except Exception as e:
                _update_req(req_id, REQ_FAILED, f"枚举 bot 所在群失败: {e}")
                return
            chats.sort(key=lambda x: (x["perm"] != "admin", x["name"]))
            _update_req(req_id, REQ_DONE, json.dumps({"bot_chats": chats}, ensure_ascii=False))
        else:
            _update_req(req_id, REQ_FAILED, f"未知动作: {action}")
    except Exception as e:
        logger.error(f"❌ gm_action 处理失败: {e}")
        _update_req(req_id, REQ_FAILED, f"处理失败: {e}")


async def process_gm_requests(manager):
    """on-demand：处理 web_requests 中 type='gm_action' 的待处理请求"""
    try:
        # [FIX-20261209-A6] 原子领取：SELECT 一条 → 条件 UPDATE(AND status=0) → 只有 rowcount==1 才算抢到。
        #   原实现先 SELECT 一批 status=0 再逐条置 RUNNING，两个 drain 并发时都能查到同一条，
        #   各启一个任务 → 同一条群管理动作执行两次（重复删消息/重复禁言）。
        for _claim in range(10):
            conn = look_db_conn()
            try:
                row = conn.execute(
                    "SELECT id, chat_id, payload FROM web_requests "
                    "WHERE type='gm_action' AND status=0 ORDER BY id ASC LIMIT 1"
                ).fetchone()
                if not row:
                    break
                won = conn.execute(
                    "UPDATE web_requests SET status=?, result=?, updated_at=? "
                    "WHERE id=? AND status=0",
                    (REQ_RUNNING, "处理中", _now(), row[0]),
                ).rowcount
                conn.commit()
            finally:
                conn.close()
            if won != 1:
                continue  # 被别人抢走了，取下一条
            req_id, chat_id, payload_raw = row[0], row[1], row[2]
            try:
                payload = json.loads(payload_raw or "{}")
            except Exception:
                payload = {}
            from core.utils import create_task_safe
            create_task_safe(_process_gm_action(manager, req_id, payload, chat_id))
    except Exception as e:
        logger.error(f"❌ gm_action 轮询异常: {e}")


# ===================== 群命令白名单内存缓存 =====================
_CMD_CACHE = {}  # chat_id(int) -> [小写命令名...]

def _load_cmd_cache():
    """启动/重载时从 gm_groups 全量加载白名单缓存。
    守卫只读内存、不查库：避免每次命令都打 sqlite（多进程 web + bot 并发易锁/IO 异常导致守卫放行）。"""
    global _CMD_CACHE
    _CMD_CACHE = {}
    try:
        for row in gm_db.get_all_groups():
            try:
                cid = int(row.get("chat_id") or 0)
            except (TypeError, ValueError):
                continue
            if not cid:
                continue
            _CMD_CACHE[cid] = [str(c).lower() for c in (row.get("cmds") or [])]
        logger.info(f"🗂 群命令白名单缓存加载：{len(_CMD_CACHE)} 个群")
    except Exception as e:
        logger.warning(f"⚠️ 群命令白名单缓存加载失败: {e}")


# ===================== 注册入口 =====================
class GmCmdGuardHandler(BaseHandler):
    """群命令白名单守卫：群聊中的命令不在该群白名单（cmds）→ 静默忽略（bot 装死）。
    白名单只决定「bot 理不理」；谁能用仍由 admin_manager 权限体系决定。"""

    handler_group = -2  # plugin_scanner 重挂时按此组挂载（-2=先拦截，命令在 -1）

    def __init__(self, manager):
        self._manager = manager
        super().__init__(callback=self._guard)  # block=True：让 ApplicationHandlerStop 同步传播，真正停止后续命令分发

    async def _guard(self, update, context):
        raise ApplicationHandlerStop

    def check_update(self, update):
        try:
            chat = update.effective_chat
            if not chat or chat.type not in ("group", "supergroup"):
                return None
            msg = update.effective_message
            text = (msg.text or msg.caption or "") if msg else ""
            if not text.startswith("/"):
                return None
            cmd = text.split()[0].lstrip("/").split("@")[0].lower()
            cmds = _CMD_CACHE.get(chat.id, [])
            # [FIX-20261024-D-20] 命令白名单守卫日志降 DEBUG（活跃群每条命令都打，原 INFO 刷屏）
            logger.debug(f"🔍 守卫检查 /{cmd} @ chat={chat.id}({chat.type}) 白名单={cmds}")
            if cmd not in cmds:
                logger.info(f"🛡 群命令白名单拦截：{chat.id} 内 /{cmd}（白名单 {cmds}）")
                return True
        except Exception as e:
            logger.warning(f"⚠️ 守卫 check_update 异常（放行）: {type(e).__name__}: {e}")
        return None


def register(manager):
    global _MANAGER
    _MANAGER = manager  # 供事件函数取 bot / 用户会话（执行者/回复者按群配置分发）
    reset_owner_cache()  # [FIX-20261214-GM5] 新会话/重载时清掉旧的本人 ID 缓存
    gm_db.init_db()
    _load_cmd_cache()  # 加载群命令白名单缓存（守卫只读内存）

    # 注册gm的drain函数到core.context（core统一调度，不再跨插件调用）
    try:
        from core.context import register_drain_hook
        register_drain_hook(process_gm_requests)
        logger.info("✅ gm的drain函数已注册到core.context")
    except Exception as e:
        logger.warning(f"注册gm drain hook失败: {e}")

    # 向 core 注册"获取群命令白名单"回调（core 不直接 import gm_db，解耦）
    try:
        from core.command_registry import register_group_cmd_whitelist_provider
        register_group_cmd_whitelist_provider(gm_db.get_all_groups)
    except Exception as e:
        logger.warning(f"注册群命令白名单回调失败: {e}")

    # 群命令白名单守卫（group=-1 最先执行；只拦截「群聊 + 命令不在白名单」）
    try:
        cmd_guard = GmCmdGuardHandler(manager)
        manager.bot_app.add_handler(cmd_guard, group=-1)
        register_system_handler(cmd_guard, "gm:cmd_guard")
        logger.info("🛡 群命令白名单守卫已挂载（群里仅响应白名单命令）")
    except Exception as e:
        logger.error(f"❌ 群命令白名单守卫挂载失败: {e}")

    # 绑定 manager
    for h in (handle_groupinfo, handle_ban, handle_unban, handle_delall, handle_gm):
        h.manager = manager

    register_handler(CommandHandler("groupinfo", handle_groupinfo), __name__)
    register_handler(CommandHandler("ban", handle_ban), __name__)
    register_handler(CommandHandler("unban", handle_unban), __name__)
    register_handler(CommandHandler("delall", handle_delall), __name__)
    register_handler(CommandHandler("delall_stop", handle_delall_stop), __name__)
    register_handler(CommandHandler("gm", handle_gm), __name__)

    # 群内查重清理 /dedup（按文件ID去重，删最旧保留最新，走 MTProto 线）
    try:
        from features.gm import dedup_command
        # [FIX-20261201-I-01] 入口改名 register → register_dedup，避免被 plugin_scanner 当插件
        #   自动加载一次、这里再调一次 → /dedup 双注册双触发
        dedup_command.register_dedup(manager)
    except Exception as e:
        logger.error(f"❌ 查重清理插件 /dedup 注册失败: {e}")

    # bot 账号群消息监听（自动治理：关键词/发言权限/防刷屏）——bot 是管理员即可生效
    register_handler(MessageHandler((tg_filters.TEXT | tg_filters.CAPTION) & ~tg_filters.COMMAND & tg_filters.ChatType.GROUPS, gm_on_bot_message), __name__)

    # MTProto 群消息监听（物理防重）
    try:
        if manager.mtproto_client and manager.mtproto_client.client:
            client = manager.mtproto_client.client
            client.remove_event_handler(gm_on_new_message)
            client.add_event_handler(gm_on_new_message, events.NewMessage)
            logger.info("📡 群管理自动监听已注册")
    except Exception as e:
        logger.error(f"❌ 群管理监听注册失败: {e}")

    # 架构重构：gm_action 改为"写入即触发"（_add_gm_request 后 trigger），不再 5 秒轮询
    logger.info("🔁 gm_action 请求执行：写入即触发（非轮询）")

    logger.info("✅ [群管理] V1.0 已就绪（多群自动治理：发言权限/关键词/防刷屏/成员管理/群设置）")
