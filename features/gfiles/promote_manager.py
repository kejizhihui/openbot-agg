#openbot\features\gfiles\promote_manager.py
"""推广转发插件入口：命令 /promote + JobQueue 5 秒轮询 promote_tasks + 自动监听（events.NewMessage）

- 只依赖 core（promote_db / promote_engine / command_registry），不 import 其它插件（架构约定）。
- 自动监听：为 enabled+auto_listen 的来源群注册事件；配置变化时重挂（remove→add，防重复触发）。
- 模块级状态（_listen_srcs / _recent）在热重载时会重建：事件只在配置开启后生效，
  重载不会回溯旧消息，故不会重复转发已处理内容；_recent 仅用于防 Telegram 重复投递。
"""
# [FIX-20261024-D-13] 已删除顶部重复的 import logging（原 L2）
import os
import asyncio
import logging
import time

from features.gfiles import promote_db, promote_engine

logger = logging.getLogger(__name__)

# 自动监听状态（模块级，热重载保留性见 docstring）
_listen_srcs = set()      # 当前已监听来源群集合
_recent = []              # 最近处理过的 "src:msg_id"（去重窗口 200 条）
_RECENT_MAX = 200


# ===================== 自动监听 =====================

# 相册聚合状态：同一 (src, grouped_id) 的消息短窗缓存后合并为一条相册转发
_album_buf = {}      # (src,gid) -> {"msgs":[...], "dst":..., "caption":..., "client":..., "cfg":...}
_album_tasks = {}    # (src,gid) -> asyncio.Task
_ALBUM_WAIT = 1.5    # 相册成员到达窗口（秒），窗口内新成员会重置计时
# 全局串行闸门（2026-10-13）：让"自动转发（实时监听）"的单发/相册发送+节奏等待统一互斥，
# 同一时刻只放行一组发送、发完按 wait_sec+0~rand_sec 节奏再放下一组——解决相册组间 1 秒连发、
# 单发与相册并发抢发的问题。仅作用于 promote_manager 的监听转发路径，不影响批量推广(_run_items)。
_auto_send_lock = asyncio.Lock()


def _dst_dedup(cfg):
    """目标群查重开关：cfg 未设（老配置）时默认开启"""
    v = (cfg or {}).get("dst_dedup")
    if v is None:
        return True
    try:
        return bool(int(v or 0))
    except (TypeError, ValueError):
        return True


def _dst_scan_limit(cfg):
    try:
        return max(10, int((cfg or {}).get("dst_scan_limit") or 300))
    except (TypeError, ValueError):
        return 300


_dst_prime_ts = {}   # dst_chat_id -> 上次目标群索引刷新时间（10 分钟一次，实时监听路径用）


def _maybe_refresh_dst(client, dst, cfg):
    """实时监听路径的索引保鲜：距上次刷新 ≥600 秒就在后台重扫目标群（不阻塞消息处理）"""
    try:
        if not _dst_dedup(cfg) or not dst:
            return
        now = time.time()
        if now - float(_dst_prime_ts.get(dst) or 0) < 600:
            return
        _dst_prime_ts[dst] = now
        from core.utils import create_task_safe as _cts
        _cts(promote_engine.ensure_dst_index(client, dst, limit=_dst_scan_limit(cfg), incremental=True))
    except Exception as e:
        logger.debug("目标群索引后台刷新调度失败: %s", e)


async def _queue_album(client, src, gid, msg, dst, caption, cfg):
    """缓存相册消息并（重新）启动合并计时"""
    akey = (src, gid)
    if akey in _album_buf:
        _album_buf[akey]["msgs"].append(msg)
        t = _album_tasks.pop(akey, None)
        if t:
            t.cancel()
    else:
        _album_buf[akey] = {"msgs": [msg], "dst": dst, "caption": caption, "client": client, "cfg": cfg}
    _album_tasks[akey] = asyncio.ensure_future(_flush_album(akey))


async def _flush_album(akey):
    """窗口结束后合并转发整组相册，成功计数 + 按 promo_every 插推广"""
    await asyncio.sleep(_ALBUM_WAIT)
    data = _album_buf.pop(akey, None)
    _album_tasks.pop(akey, None)
    if not data or not data.get("msgs"):
        return
    try:
        # 🆕 目标群查重：剔除"目标群里已经有"的成员，只补发缺失的（防止残缺相册/重复相册）
        if data.get("cfg") and _dst_dedup(data["cfg"]):
            try:
                keep, dropped = promote_engine.filter_dst_dups(data["msgs"], data["dst"])
            except Exception as e:
                logger.warning("⚠️ 相册目标群查重失败（按原样发送）: %s", e)
                keep, dropped = data["msgs"], 0
            if dropped:
                if not keep:
                    promote_db.add_auto_log(data["cfg"]["id"], data["cfg"]["src_chat_id"],
                                            (data["msgs"][0].id if data.get("msgs") else 0),
                                            data["dst"], "skip", "目标群已存在(整组相册)")
                    logger.debug("⏭ 相册整组已在目标群，跳过")
                    return
                logger.info("📇 相册剔除已在目标群的 %s 个成员（剩 %s 个待发）", dropped, len(keep))
                data["msgs"] = keep
        # 合并时用全组消息重建 caption（文件列表含整组文件名）
        caption = promote_engine._build_caption(
            data["msgs"][0], data["cfg"].get("caption_mode"), data["cfg"].get("custom_text"),
            with_tag=bool(data["cfg"].get("tag")),
            with_filename=bool(data["cfg"].get("filename")),
            msgs=data["msgs"])
        # 全局串行闸门：相册组"节奏等待+发送"互斥，保证相册组之间、与单发之间都有节奏间隔
        async with _auto_send_lock:
            # 转发节奏前置：相册组转发前先按 wait_sec+0~rand_sec 等待（含首组）
            await _throttle_auto(int(data["cfg"].get("wait_sec") or 0), int(data["cfg"].get("rand_sec") or 0))
            res = await promote_engine._send_album(
                data["client"], data["msgs"], data["dst"], caption=caption, cfg=data["cfg"])
            ok = res[0] if isinstance(res, (tuple, list)) else bool(res)
            ok_src = res[2] if (isinstance(res, (tuple, list)) and len(res) > 2) else None
            if ok:
                # 相册成功 → 组内每个文件按文件ID去重标记
                # [FIX-20261227-C6] 只标真正发成功的成员，并带上目标群，避免换群时误判"已转过"
                if int(data["cfg"].get("skip_dup") or 0):
                    for mm in (ok_src if ok_src is not None else (data.get("msgs") or [])):
                        dd = promote_engine._msg_doc_id(mm)
                        if dd is not None:
                            promote_db.mark_dup(data["cfg"]["id"], data["cfg"]["src_chat_id"], dd, data["dst"])
                try:
                    promote_engine.mark_dst_index(data["dst"], data.get("msgs") or [], ok_src=ok_src)
                except Exception:
                    pass
                promote_db.inc_auto_count(data["cfg"]["id"])
                promote_db.add_auto_log(data["cfg"]["id"], data["cfg"]["src_chat_id"],
                                        (data["msgs"][0].id if data.get("msgs") else 0),
                                        data["dst"], "success", "相册聚合转发")
                # 游标实时推进：相册组用组内最大消息id → 停机重启补扫可补后续新增
                promote_db.set_last_scan(data["cfg"]["id"],
                                         max((m.id for m in (data.get("msgs") or [])), default=0))
                promo_every = int(data["cfg"].get("promo_every") or 0)
                if promo_every > 0:
                    _auto_promo_count[data["cfg"]["id"]] = _auto_promo_count.get(data["cfg"]["id"], 0) + 1
                    if _auto_promo_count[data["cfg"]["id"]] % promo_every == 0:
                        await promote_engine._send_promo(data["client"], data["dst"], data["cfg"])
            else:
                promote_db.add_auto_log(data["cfg"]["id"], data["cfg"]["src_chat_id"],
                                        (data["msgs"][0].id if data.get("msgs") else 0),
                                        data["dst"], "fail", "相册聚合发送失败")
    except Exception as e:
        logger.warning("⚠️ 相册聚合转发失败 cfg=%s: %s", data["cfg"].get("id"), e)
        promote_db.add_auto_log(data["cfg"].get("id") or 0, data["cfg"].get("src_chat_id") or 0,
                                (data["msgs"][0].id if data.get("msgs") else 0),
                                data.get("dst") or 0, "fail", "相册异常: %s" % e)


async def _on_new_message(event):
    """来源群新消息 → 匹配配置转发（多配置并存时逐条执行）"""
    src = event.chat_id
    try:
        cfgs = [c for c in promote_db.list_configs()
                if c["enabled"] and c["auto_listen"] and c["src_chat_id"] == src]
        if not cfgs:
            return
        msg_id = event.message.id
        key = "%s:%s" % (src, msg_id)
        if key in _recent:
            return
        _recent.append(key)
        if len(_recent) > _RECENT_MAX:
            del _recent[:len(_recent) - _RECENT_MAX]

        client = event.client
        for cfg in cfgs:
            try:
                if not promote_engine._match_media_type(event.message, cfg.get("filters") or "all"):
                    continue
                # 🆕 目标群索引保鲜（每 10 分钟后台重扫一次，用于"目标群是否已有"判定）
                _maybe_refresh_dst(client, cfg["dst_chat_id"], cfg)
                # 跳过重复（文件ID去重）：已转发过的文件不再重复转发
                skip_dup = int(cfg.get("skip_dup") or 0)
                doc_id = promote_engine._msg_doc_id(event.message) if skip_dup else None
                if skip_dup and doc_id is not None and promote_db.is_dup(cfg["id"], src, doc_id, cfg["dst_chat_id"]):
                    logger.debug("⏭ 跳过重复文件（cfg#%s doc=%s）", cfg["id"], doc_id)
                    promote_db.add_auto_log(cfg["id"], src, msg_id, cfg["dst_chat_id"], "skip", "重复文件(已转发过)")
                    continue
                caption = promote_engine._build_caption(
                    event.message, cfg.get("caption_mode"), cfg.get("custom_text"),
                    with_tag=bool(cfg.get("tag")),
                    with_filename=bool(cfg.get("filename")),
                    msg_ids=[msg_id] if cfg.get("filename") else None)
                gid = getattr(event.message, "grouped_id", None)
                if int(cfg.get("album") or 0) and gid:
                    # 相册聚合：缓存同组消息，短窗后合并为一条相册转发（caption 在合并时用全组重建）
                    # 相册强制用 user 发送（Bot API 无 grouped_id，无法用 bot 重组相册保样式）
                    await _queue_album(client, src, gid, event.message, cfg["dst_chat_id"], None, cfg)
                else:
                    # 🆕 目标群查重：目标群里已经有这个文件 → 跳过（防止"群里明明有了还再发一遍"）
                    if _dst_dedup(cfg) and promote_engine.dst_has(event.message, cfg["dst_chat_id"]):
                        promote_db.add_auto_log(cfg["id"], src, msg_id, cfg["dst_chat_id"], "skip", "目标群已存在(同文件)")
                        continue
                    # 发送执行者：cfg.send_by=bot → 单文件用 Bot API 发送（user 下载→bot 上传），失败回落 user
                    send_by = "bot" if str(cfg.get("send_by") or "user") in ("bot", "Bot", "BOT") else "user"
                    # 全局串行闸门：单发"节奏等待+发送"与相册/其它单发互斥，保证转发的节奏间隔真实生效
                    async with _auto_send_lock:
                        # 转发节奏前置：每条（含第一条）转发前先按 wait_sec+0~rand_sec 等待，
                        # 让"延迟转发"真实生效（原先在转发成功后 sleep，单条转发动作即时、节奏形同虚设）
                        await _throttle_auto(int(cfg.get("wait_sec") or 0), int(cfg.get("rand_sec") or 0))
                        res = "failed"
                        if send_by == "bot":
                            try:
                                from core.context import get_manager
                                bot = promote_engine._get_bot(get_manager())
                                ok, _sm = await promote_engine._send_via_bot(
                                    bot, client, event.message, cfg["dst_chat_id"], caption=caption)
                                res = "success" if ok else "failed"
                            except Exception as e:
                                logger.warning("⚠️ bot 发送失败回落 user: %s", e)
                                res = "failed"
                        if res != "success":
                            res = await promote_engine._send_once(
                                client, src, msg_id, cfg["dst_chat_id"], caption=caption)
                        if res == "success":
                            logger.debug("👂 自动监听转发成功 src=%s msg=%s → dst=%s", src, msg_id, cfg["dst_chat_id"])
                            promote_engine.mark_dst_index(cfg["dst_chat_id"], event.message)
                            if skip_dup and doc_id is not None:
                                promote_db.mark_dup(cfg["id"], src, doc_id, cfg["dst_chat_id"])
                            promote_db.inc_auto_count(cfg["id"])
                            promote_db.add_auto_log(cfg["id"], src, msg_id, cfg["dst_chat_id"], "success", "")
                            # 游标实时推进：记录已转发到的最新消息id → 停机重启补扫才能补停机期间漏转的
                            promote_db.set_last_scan(cfg["id"], msg_id)
                            # 按 promo_every 计数插入推广（每配置独立计数）
                            promo_every = int(cfg.get("promo_every") or 0)
                            if promo_every > 0:
                                _auto_promo_count[cfg["id"]] = _auto_promo_count.get(cfg["id"], 0) + 1
                                if _auto_promo_count[cfg["id"]] % promo_every == 0:
                                    await promote_engine._send_promo(client, cfg["dst_chat_id"], cfg)
                        else:
                            promote_db.add_auto_log(cfg["id"], src, msg_id, cfg["dst_chat_id"], "fail", "发送失败(单条)")
            except Exception as e:
                logger.warning("⚠️ 自动监听转发失败 cfg=%s msg=%s: %s", cfg.get("id"), msg_id, e)
                promote_db.add_auto_log(cfg.get("id") or 0, src, msg_id, cfg.get("dst_chat_id") or 0, "fail", "异常: %s" % e)
    except Exception as e:
        logger.warning("⚠️ 自动监听处理异常: %s", e)


_auto_promo_count = {}   # cfg_id → 已转发计数（每 promo_every 插推广）


def _sync_auto_listen(manager):
    """遍历 enabled+auto_listen 配置，重挂来源群监听（差集/变化才动）"""
    global _listen_srcs
    try:
        client = manager.mtproto_client.client if manager.mtproto_client else None
        if not client:
            _listen_srcs = set()
            return
        import telethon.events as tg_events
        target = {c["src_chat_id"] for c in promote_db.list_configs()
                  if c["enabled"] and c["auto_listen"] and c["src_chat_id"]}
        if target == _listen_srcs:
            return
        # 变化 → 全量重挂（remove→add，防重复触发）
        try:
            client.remove_event_handler(_on_new_message)
        except Exception:
            pass
        if target:
            client.add_event_handler(_on_new_message, tg_events.NewMessage(incoming=True, chats=list(target)))
            logger.info("👂 自动监听已更新：%s 个来源群", len(target))
        _listen_srcs = set(target)
    except Exception as e:
        logger.warning("⚠️ 自动监听同步失败: %s", e)


# ===================== 启动补扫（停机期间漏转补发） =====================

async def _startup_flush_album(client, src, dst, msgs, cfg):
    """补扫时：相册整组聚合补发（升序遍历已保证同组连续、组完整）。返回组内最大消息id。"""
    cid = cfg["id"]
    max_id = max((m.id for m in msgs if m), default=0)
    try:
        # 强制去重：组内所有文件均已转发过 → 跳过整组（补扫不重转已转相册，与规则 skip_dup 无关）
        doc_ids = [d for d in (promote_engine._msg_doc_id(mm) for mm in msgs) if d is not None]
        if doc_ids and all(promote_db.is_dup(cid, src, d, dst) for d in doc_ids):
            promote_db.add_auto_log(cid, src, max_id, dst, "skip", "重复相册(已转发过)")
            return max_id
        # 🆕 目标群查重：剔除目标群已存在的成员，只补发缺失的
        if _dst_dedup(cfg):
            try:
                keep, dropped = promote_engine.filter_dst_dups(msgs, dst)
            except Exception as e:
                logger.warning("⚠️ 补扫相册目标群查重失败（按原样发送）: %s", e)
                keep, dropped = msgs, 0
            if dropped:
                if not keep:
                    promote_db.add_auto_log(cid, src, max_id, dst, "skip", "目标群已存在(整组相册)")
                    return max_id
                logger.info("📇 补扫相册剔除已在目标群的 %s 个成员（剩 %s 个待发）", dropped, len(keep))
                msgs = keep
        caption = promote_engine._build_caption(
            msgs[0], cfg.get("caption_mode"), cfg.get("custom_text"),
            with_tag=bool(cfg.get("tag")),
            with_filename=bool(cfg.get("filename")),
            msgs=msgs)
        # [FIX-20261213-PM1] 补扫与实时监听共用同一把发送闸门，避免两条路径各睡各的、对同一目标群连发
        async with _auto_send_lock:
            res = await promote_engine._send_album(client, msgs, dst, caption=caption, cfg=cfg)
        ok = res[0] if isinstance(res, (tuple, list)) else bool(res)
        ok_src = res[2] if (isinstance(res, (tuple, list)) and len(res) > 2) else None
        if ok:
            for mm in (ok_src if ok_src is not None else msgs):   # 强制去重：只记真正发成功的成员
                dd = promote_engine._msg_doc_id(mm)
                if dd is not None:
                    promote_db.mark_dup(cid, src, dd, dst)
            try:
                promote_engine.mark_dst_index(dst, msgs, ok_src=ok_src)
            except Exception:
                pass
            promote_db.inc_auto_count(cid)
            promote_db.add_auto_log(cid, src, max_id, dst, "success", "启动补扫·相册")
        else:
            promote_db.add_auto_log(cid, src, max_id, dst, "fail", "启动补扫·相册发送失败")
    except Exception as e:
        logger.warning("⚠️ 启动补扫相册失败 cfg=%s: %s", cid, e)
        promote_db.add_auto_log(cid, src, max_id, dst, "fail", "启动补扫异常: %s" % e)
    return max_id


async def _startup_send_one(client, manager, src, msg, dst, cfg):
    """补扫时：单条媒体补发（尊重 send_by；强制文件ID去重）。返回 (ok, msg_id)。"""
    cid = cfg["id"]; mid = msg.id
    try:
        if not promote_engine._match_media_type(msg, cfg.get("filters") or "all"):
            return True, mid  # 非目标媒体，不计成功但推进游标
        # 强制去重：补扫永远跳过已转发过的文件（与规则 skip_dup 无关，避免补扫重转已转内容）
        doc_id = promote_engine._msg_doc_id(msg)
        if doc_id is not None and promote_db.is_dup(cid, src, doc_id, dst):
            promote_db.add_auto_log(cid, src, mid, dst, "skip", "重复文件(已转发过)")
            return True, mid
        # 🆕 目标群查重：目标群已有该文件 → 跳过
        if _dst_dedup(cfg) and doc_id is not None and promote_engine.dst_has(msg, dst):
            promote_db.add_auto_log(cid, src, mid, dst, "skip", "目标群已存在(同文件)")
            return True, mid
        caption = promote_engine._build_caption(
            msg, cfg.get("caption_mode"), cfg.get("custom_text"),
            with_tag=bool(cfg.get("tag")),
            with_filename=bool(cfg.get("filename")),
            msg_ids=[mid] if cfg.get("filename") else None)
        send_by = "bot" if str(cfg.get("send_by") or "user") in ("bot", "Bot", "BOT") else "user"
        res = "failed"
        # [FIX-20261213-PM1] 补扫发送进同一道 `_auto_send_lock`，与实时监听互斥（原来两条路径并发刷同一群）
        async with _auto_send_lock:
            if send_by == "bot":
                try:
                    bot = promote_engine._get_bot(manager)
                    ok, _sm = await promote_engine._send_via_bot(bot, client, msg, dst, caption=caption)
                    res = "success" if ok else "failed"
                except Exception as e:
                    logger.warning("⚠️ 补扫 bot 发送失败回落 user: %s", e)
                    res = "failed"
            if res != "success":
                res = await promote_engine._send_once(client, src, mid, dst, caption=caption)
        if res == "success":
            if doc_id is not None:   # 强制去重：总是记录已转发
                promote_db.mark_dup(cid, src, doc_id, dst)
            try:
                promote_engine.mark_dst_index(dst, msg)
            except Exception:
                pass
            promote_db.inc_auto_count(cid)
            promote_db.add_auto_log(cid, src, mid, dst, "success", "启动补扫")
        else:
            promote_db.add_auto_log(cid, src, mid, dst, "fail", "启动补扫发送失败")
        return True, mid
    except Exception as e:
        logger.warning("⚠️ 启动补扫单条失败 cfg=%s msg=%s: %s", cid, mid, e)
        promote_db.add_auto_log(cid, src, mid, dst, "fail", "启动补扫异常: %s" % e)
        return False, mid


async def _throttle_auto(wait_s, rand_s):
    """自动转发限速（转发节奏）：固定秒 + 0~随机秒，防单次/补扫灌废频道。"""
    import random as _r
    w = int(wait_s or 0); r = int(rand_s or 0)
    if w or r:
        await asyncio.sleep(w + _r.randint(0, max(0, r)))


async def _startup_scan_cfg(manager, cfg):
    """启动补扫：扫描来源群 (last_scan, 启动时刻最新id] 区间的消息，按规则参数补转发。
    纯补漏：不插推广、不计数推广。相册聚合沿用规则；**强制文件ID去重**（补扫不重转已转内容，与规则 skip_dup 无关）；**可被停止/删除/关闭补扫中断**。"""
    client = manager.mtproto_client.client if manager and manager.mtproto_client else None
    if not client:
        return
    cid = cfg.get("id"); src = cfg.get("src_chat_id"); dst = cfg.get("dst_chat_id")
    if not cid or not src or not dst:
        return
    try:
        last = int(cfg.get("last_scan") or 0)
        wait_s = int(cfg.get("wait_sec") or 0); rand_s = int(cfg.get("rand_sec") or 0)
        # 启动时刻上界：来源群当前最新消息 id（补扫只补到这里，之后交给实时监听，两边不相交）
        top = last
        try:
            lm = await client.get_messages(src, limit=1)
            if lm:
                top = lm[0].id
        except Exception as e:
            logger.warning("⚠️ 补扫取最新消息id失败 src=%s: %s", src, e)
        if top is None or top <= last:
            promote_db.set_last_scan(cid, top or last)
            return
        # 🆕 首次启动（游标无有效值=0）：不补全量历史，游标直接初始化为最新，从当下开始监听
        #   ——避免新规则/未补扫过的规则首次启动把该群全部历史从头推到目标，灌废频道
        if last <= 0:
            promote_db.set_last_scan(cid, top)
            logger.info("🆕 首次启动补扫 cfg#%s：游标初始化为最新 %s（不补历史，从当下监听）", cid, top)
            return
        logger.info("🔁 启动补扫开始 cfg#%s src=%s → dst=%s 区间(%s,%s]", cid, src, dst, last, top)
        pending_album = None  # (gid, [msgs])
        n = 0
        async for m in client.iter_messages(src, min_id=last, max_id=top, reverse=True):
            # 可停止：规则被删除/停止/关闭补扫 → 立即中止（解决"点停止/删规则停不掉补扫"）
            _cur = promote_db.get_config(cid)
            if _cur is None or not _cur.get("enabled") or not int(_cur.get("start_scan") or 0):
                logger.info("⏹ 启动补扫被停止/删除/关闭补扫，cfg#%s 中止（游标已停在 %s）", cid, last)
                break
            gid = getattr(m, "grouped_id", None)
            if int(cfg.get("album") if cfg.get("album") is not None else 1) and gid:
                if pending_album and pending_album[0] != gid:
                    _m = await _startup_flush_album(client, src, dst, pending_album[1], cfg)
                    promote_db.set_last_scan(cid, _m)   # 相册flush后立即推进游标到组内最大id
                    n += len(pending_album[1])
                    await _throttle_auto(wait_s, rand_s)
                if not pending_album or pending_album[0] != gid:
                    pending_album = (gid, [])
                pending_album[1].append(m)
                continue
            if pending_album:
                _m = await _startup_flush_album(client, src, dst, pending_album[1], cfg)
                promote_db.set_last_scan(cid, _m)   # 相册flush后立即推进游标
                n += len(pending_album[1])
                await _throttle_auto(wait_s, rand_s)
                pending_album = None
            ok, mid = await _startup_send_one(client, manager, src, m, dst, cfg)
            promote_db.set_last_scan(cid, mid)   # 每条推进游标（中断可续扫，配合 skip_dup）
            n += 1
            await _throttle_auto(wait_s, rand_s)
        if pending_album:
            _m = await _startup_flush_album(client, src, dst, pending_album[1], cfg)
            promote_db.set_last_scan(cid, _m)   # 末尾相册flush后立即推进游标
            n += len(pending_album[1])
            await _throttle_auto(wait_s, rand_s)
        # 全部完成：游标推进到上界
        promote_db.set_last_scan(cid, top)
        logger.info("✅ 启动补扫完成 cfg#%s 处理 %s 条，游标→%s", cid, n, top)
    except Exception as e:
        logger.warning("⚠️ 启动补扫中断 cfg#%s: %s", cid, e)


# ===================== 任务轮询 =====================

# [FIX-20261227-C8] 任务假活看门狗阈值（秒）
STALL_SEC_SEND = int(os.getenv("PROMOTE_STALL_SEND", "600"))
STALL_SEC_SCAN = int(os.getenv("PROMOTE_STALL_SCAN", "2400"))


async def _stall_watchdog(manager):
    """[FIX-20261227-C8] 任务假活看门狗。

    背景：任务协程一旦挂在悬空的 RPC 上，promote_tasks 的 status 会永远留在 1——
    页面显示「🟢 执行中」，进度不再变化，也不会自己恢复（实测卡死 13 分钟以上，
    用户看到的就是"任务没反应"）。这里每 60 秒比对一次运行中任务的进度指纹：
        指纹 = (processed, success_files, total, updated_at)

    [FIX-20261228-S1] 改两级判定，解决「状态显示失败、实际还在发」：
      ① 达到阈值（600s / 扫描 2400s）先只把问题追加进详情错误清单，**状态保持 1「执行中」**；
         写错误明细不走 updated_at，不会把自己的计时戳重置；
      ② 再持续一个阈值（累计 2 倍）依旧没有任何进度 → 才判死，写 status=3，
         引擎各检查点遇 3 会体面退出（见 promote_engine 的 status in (3,4)）。
    """
    import time as _t
    _last = {}   # task_id -> [指纹, 首次观察时间, 已警告次数]
    while True:
        try:
            await asyncio.sleep(int(os.getenv("PROMOTE_WATCHDOG_SEC", "60")))
            for t in (promote_db.list_tasks(limit=50) or []):
                tid = t.get("id")
                if int(t.get("status") or 0) != 1:
                    _last.pop(tid, None)
                    continue
                fp = (t.get("processed"), t.get("success_files"),
                      int(t.get("total") or 0), t.get("updated_at"))
                prev = _last.get(tid)
                if not prev or prev[0] != fp:
                    _last[tid] = [fp, _t.time(), 0]
                    continue
                idle = _t.time() - prev[1]
                limit = STALL_SEC_SEND if int(t.get("processed") or 0) > 0 else STALL_SEC_SCAN
                if idle >= limit * 2:
                    logger.error(
                        "🛑 任务 #%s 判定卡死：%s 秒进度无变化（processed=%s / 文件 %s / 总数 %s），标异常终止",
                        tid, int(idle), t.get("processed"), t.get("success_files"), t.get("total"))
                    promote_db.update_task_progress(tid, status=3)
                    promote_db.append_task_error(
                        tid, "🛑 进度停滞 %s 秒无变化（已处理 %s / 文件 %s / 总数 %s），判定异常终止；点「重试」可续跑，已发的靠判重跳过"
                        % (int(idle), t.get("processed"), t.get("success_files"), t.get("total")))
                    _last.pop(tid, None)
                elif idle >= limit and prev[2] == 0:
                    prev[2] = 1
                    logger.warning("⏳ 任务 #%s 已 %s 秒无进度（仍在等待，状态保持执行中）", tid, int(idle))
                    promote_db.append_task_error(
                        tid, "⏳ 检测到 %s 秒无进度（已处理 %s / 文件 %s / 总数 %s），仍在等待，未判失败"
                        % (int(idle), t.get("processed"), t.get("success_files"), t.get("total")))
        except Exception as e:
            logger.warning("⚠️ 任务看门狗异常（继续运行）: %s", e)


async def process_promote(manager):
    """on-demand：有任务才执行（同步自动监听 + 领取 promote_tasks(status=0)）"""
    if not manager:
        return
    try:
        _sync_auto_listen(manager)
        for t in promote_db.list_pending_tasks(limit=3):
            # 原子认领：抢不到说明别的 drain 已经拿走，跳过
            try:
                if not promote_db.claim_task(t["id"]):
                    continue
            except Exception:
                continue
            # 后台异步跑推广任务，不占住巡逻协程
            async def _run_bg_task(task_id):
                try:
                    await asyncio.wait_for(
                        promote_engine.run_promote_task(manager, task_id),
                        timeout=None  # 不设硬超时，用户可随时从页面停止
                    )
                except asyncio.TimeoutError:
                    # [FIX-20261024-D-14] timeout=None 永不触发 TimeoutError，原日志"执行超时(1小时)"误导
                    logger.error("❌ 推广任务 #%s 被 wait_for 异常中断", task_id)
                    promote_db.update_task_progress(task_id, status=3, error="任务异常中断")
                except Exception as e:
                    logger.error("❌ 推广任务 #%s 执行异常: %s", task_id, e)
                    promote_db.update_task_progress(task_id, status=3, error=str(e))
            from core.utils import create_task_safe
            create_task_safe(_run_bg_task(t["id"]))
        # 还有待执行任务：自链再触发（promote_tasks 不在 web_requests，drain 的 pending 不包含它们）
        if promote_db.list_pending_tasks(limit=1):
            try:
                from features.gfiles import context as _ctx
                _ctx.trigger()
            except Exception:
                pass
    except Exception as e:
        logger.warning("⚠️ 推广处理异常: %s", e)


# ===================== 插件入口 =====================

def register(manager):
    promote_db.init_db()
    # 重启自动续跑：把上次中断（status=1）的转发任务重置为待处理，启动后从断点续跑
    try:
        n = promote_db.reset_interrupted_tasks()
        if n:
            logger.info("🔁 启动恢复：%s 个中断转发任务已重置为续跑", n)
    except Exception as e:
        logger.warning("⚠️ 启动恢复中断任务失败: %s", e)
    # 无条件触发 core 调度：消费所有遗留 status=0 任务（含刚恢复的），保证重启后自动续跑
    try:
        from core.context import trigger as _core_trigger
        _core_trigger()
    except Exception as e:
        logger.warning("⚠️ 启动触发续跑调度失败: %s", e)
    # 架构重构：推广任务改为"写入即触发"（create_task 后 trigger），不再 5 秒轮询
    logger.info("📤 推广转发插件已注册（Web: /promote.html，写入即触发）")
    # 自动监听转发：启动即挂载来源群事件监听（对齐 at_downloader 范式，不依赖任务触发才激活）
    try:
        if manager.mtproto_client and manager.mtproto_client.client:
            _sync_auto_listen(manager)
            logger.info("🔁 自动监听转发已挂载（启用 auto_listen 的配置生效）")
        else:
            logger.warning("⚠️ MTProto 未就绪，自动监听转发暂未挂载（有转发任务触发后将自动补挂）")
    except Exception as e:
        logger.error("❌ 自动监听挂载失败: %s", e)
    # 启动补扫：对启用+auto_listen+start_scan 的规则，后台补扫停机期间漏转消息（纯补漏，不插推广）
    try:
        from core.utils import create_task_safe as _cts
        if manager and manager.mtproto_client and manager.mtproto_client.client:
            for _c in promote_db.list_auto_rules():
                if (_c.get("enabled") and int(_c.get("start_scan") or 1)
                        and _c.get("src_chat_id") and _c.get("dst_chat_id")):
                    _cts(_startup_scan_cfg(manager, _c))
    except Exception as e:
        logger.warning("⚠️ 启动补扫调度失败: %s", e)
    # 🆕 目标群已有文件索引：启动时为启用规则的每个目标群扫一遍（后台跑，不阻塞启动）
    #   作用：实时/补扫/批量三条路径在发送前都能"排除目标群里已经有的文件"
    try:
        from core.utils import create_task_safe as _cts0
        if manager and manager.mtproto_client and manager.mtproto_client.client:
            _cnt = 0
            for _c in promote_db.list_auto_rules():
                if _c.get("enabled") and _c.get("dst_chat_id") and _dst_dedup(_c):
                    _cts0(promote_engine.ensure_dst_index(
                        manager.mtproto_client.client, _c["dst_chat_id"], limit=_dst_scan_limit(_c),
                        incremental=True))
                    _cnt += 1
            if _cnt:
                logger.info("📇 目标群索引预扫描已启动：%s 个目标群", _cnt)
    except Exception as e:
        logger.warning("⚠️ 目标群索引预扫描调度失败: %s", e)
    # [FIX-20261227-C8] 启动任务假活看门狗：进度长时间不动 → 自动标异常，页面不再显示成"执行中"
    try:
        from core.utils import create_task_safe as _cts_w
        _cts_w(_stall_watchdog(manager))
        logger.info("🐕 任务假活看门狗已启动（发送阶段 %ss / 扫描阶段 %ss 无进度即判卡死）",
                    STALL_SEC_SEND, STALL_SEC_SCAN)
    except Exception as e:
        logger.warning("⚠️ 任务看门狗启动失败: %s", e)


# ---- 配置热更新（保存后由 core.config_runtime 调用）----
def _refresh_from_env():
    """重算本模块的模块级常量（保存配置后由 core.config_runtime 调用）"""
    global STALL_SEC_SEND, STALL_SEC_SCAN
    STALL_SEC_SEND = int(os.getenv("PROMOTE_STALL_SEND", "600"))
    STALL_SEC_SCAN = int(os.getenv("PROMOTE_STALL_SCAN", "2400"))

try:
    from core.config_runtime import register_refresher as _reg_cfg_rt
    _reg_cfg_rt(_refresh_from_env)
except Exception:  # pragma: no cover
    pass
