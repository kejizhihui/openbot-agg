# -*- coding: utf-8 -*-
"""自动推广转发 管理逻辑（Web /ztzf）。

自动推广转发 = 推广转发的自动模式：配置「来源群 → 目标群 + 附带文字/推广插入」后即自动运行，
来源群每来一条新消息就自动转发到目标群。规则复用 promote_configs（auto_listen=1）作为存储，
因此与推广转发的自动监听（promote_manager._on_new_message）天然打通，无需新后台循环。

关键约束：
- 同一「来源 a → 目标 b」只允许存在一条规则（唯一校验），避免两条同时转发重复/混乱。
- 无「自动开关」：规则创建即运行（enabled=1）。
- 状态：运行中 / 停止 / 故障（故障 = 已启用但 MTProto 未连接，无法监听）。
"""
import logging

from features.gfiles import promote_db, promote_manager

logger = logging.getLogger(__name__)


def _mt_ok():
    """主进程 MTProto 是否就绪（决定规则是否真能监听）"""
    try:
        from core import watch_monitor as _wm
        mgr = getattr(_wm, "_manager", None)
        c = mgr.mtproto_client.client if mgr and mgr.mtproto_client else None
        return bool(c and c.is_connected())
    except Exception:
        return True  # 状态未知时不误报故障


def _rule_view(r):
    """规则行 → 前端展示结构（含已转计数 + 状态）"""
    enabled = 1 if r.get("enabled") else 0
    if enabled and not _mt_ok():
        status = "故障"
    else:
        status = "运行中" if enabled else "停止"
    return {
        "id": r["id"],
        "src_chat_id": r["src_chat_id"],
        "dst_chat_id": r["dst_chat_id"],
        "caption_mode": r.get("caption_mode") or 0,
        "custom_text": r.get("custom_text") or "",
        "tag": r.get("tag") or 0,
        "filename": r.get("filename") or 0,
        "album": r.get("album") if r.get("album") is not None else 1,
        "promo_every": r.get("promo_every") or 0,
        "promo_mode": r.get("promo_mode") or 0,
        "promo_src_chat_id": r.get("promo_src_chat_id"),
        "promo_msg_id": r.get("promo_msg_id"),
        "promo_text": r.get("promo_text") or "",
        "relay": r.get("relay_download") or 0,
        "send_by": "bot" if str(r.get("send_by") or "user") in ("bot", "Bot", "BOT") else "user",
        "skip_dup": 1 if r.get("skip_dup") else 0,
        "start_scan": 1 if r.get("start_scan") else 0,
        "wait_sec": r.get("wait_sec") or 0,
        "rand_sec": r.get("rand_sec") or 0,
        "count": r.get("auto_count") or 0,
        "status": status,
        "created_at": r.get("created_at"),
    }


def get_rules():
    """列出全部自动推广转发规则（含已转计数）"""
    return [_rule_view(r) for r in promote_db.list_auto_rules()]


def _sync_auto_listen():
    """保存/删除/启停后同步自动监听（差集才动）"""
    try:
        from core import watch_monitor as _wm
        mgr = getattr(_wm, "_manager", None)
        if mgr:
            promote_manager._sync_auto_listen(mgr)
    except Exception as e:
        logger.warning("⚠️ 自动监听同步失败: %s", e)


def save(body):
    """创建/更新自动推广转发规则。

    body: src_ids/dst_ids（多选，兼容 src_chat_id/dst_chat_id 单选）, caption_mode, custom_text, tag,
          filename, promo_every, promo_mode, promo_text, relay, [id]
    多来源 × 多目标 = 每组合创建一条规则（自动监听）。
    """
    src_ids = body.get("src_ids")
    dst_ids = body.get("dst_ids")
    # 兼容旧单选字段
    if src_ids is None and body.get("src_chat_id"):
        src_ids = [body.get("src_chat_id")]
    if dst_ids is None and body.get("dst_chat_id"):
        dst_ids = [body.get("dst_chat_id")]
    def _num(x):
        s = str(x).strip()
        return s.lstrip('-').isdigit()
    src_ids = [int(x) for x in (src_ids or []) if _num(x)]
    dst_ids = [int(x) for x in (dst_ids or []) if _num(x)]
    if not src_ids or not dst_ids:
        return {"error": "请先选择来源群与目标群"}
    cfg_id = body.get("id")
    created, skipped = [], []

    for src in src_ids:
        for dst in dst_ids:
            exist = promote_db.find_auto_rule(src, dst)
            if exist and (not cfg_id or int(exist["id"]) != int(cfg_id)):
                skipped.append({"src": src, "dst": dst})
                continue
            data = {
                "id": (cfg_id if (cfg_id and src == src_ids[0] and dst == dst_ids[0]) else None),
                "src_chat_id": src,
                "dst_chat_id": dst,
                "caption_mode": body.get("caption_mode", 0),
                "custom_text": body.get("custom_text", ""),
                "tag": 1 if body.get("tag") else 0,
                "filename": 1 if body.get("filename") else 0,
                "album": 1 if body.get("album", 1) else 0,
                "promo_every": body.get("promo_every", 0),
                "promo_mode": body.get("promo_mode", 0),
                "promo_src_chat_id": body.get("promo_src_chat_id") or None,
                "promo_msg_id": body.get("promo_msg_id") or None,
                "promo_text": body.get("promo_text", ""),
                "relay_download": 1 if body.get("relay") else 0,
                "send_by": "bot" if str(body.get("send_by") or "user") in ("bot", "Bot", "BOT") else "user",
                "skip_dup": 1 if body.get("skip_dup") else 0,
                "start_scan": 1 if body.get("start_scan", 1) else 0,
                "wait_sec": body.get("wait_sec", 5),
                "rand_sec": body.get("rand_sec", 3),
                # 规则即自动监听、创建即运行
                "auto_listen": 1,
                "enabled": 1,
            }
            created.append(promote_db.save_config(data))
    _sync_auto_listen()
    msg = "✅ 已创建 %d 条自动推广转发规则" % len(created)
    if skipped:
        msg += "（%d 组已存在跳过）" % len(skipped)
    return {"ok": True, "ids": created, "count": len(created), "skipped": skipped, "msg": msg}


def delete(body):
    """删除规则"""
    cfg_id = body.get("id")
    if not cfg_id:
        return {"error": "缺少规则 id"}
    promote_db.delete_config(cfg_id)
    _sync_auto_listen()
    return {"ok": True}


def set_state(body):
    """启动/停止：body {id, state: 'start'|'stop'}"""
    cfg_id = body.get("id")
    if not cfg_id:
        return {"error": "缺少规则 id"}
    state = body.get("state", "stop")
    cfg = promote_db.get_config(cfg_id)
    if not cfg:
        return {"error": "规则不存在"}
    promote_db.set_config_state(cfg_id, 1 if state == "start" else 0)
    _sync_auto_listen()
    return {"ok": True}


def reset_count(body):
    """重置某规则已转计数"""
    cfg_id = body.get("id")
    if not cfg_id:
        return {"error": "缺少规则 id"}
    promote_db.reset_auto_count(cfg_id)
    return {"ok": True}


def get_logs(body=None, limit=200, cfg_id=None, result=None):
    """列出自动转发记录（本规则产生的成功/失败/跳过明细）"""
    rows = promote_db.list_auto_logs(limit=int(body.get("limit", 200)) if body else int(limit),
                                     cfg_id=cfg_id or (body.get("cfg_id") if body else None),
                                     result=result or (body.get("result") if body else None))
    return {"ok": True, "logs": rows}


def clear_logs(body=None, cfg_id=None):
    """清空自动转发记录（可按规则号）"""
    promote_db.clear_auto_logs(cfg_id=cfg_id or (body.get("cfg_id") if body else None))
    return {"ok": True}
