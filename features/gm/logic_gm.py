# openbot\features\gm\logic_gm.py
"""
【群管理 web 逻辑层】供 web_server（7777）调用，无 MTProto 依赖。
- 群配置读写（gm_groups，独立库）
- 群候选列表（复用 dialogs 表）
- 成员操作 / 群设置执行 → 写入 gm_action 请求，由 bot 主进程消费（走 web_requests 桥）
"""
import json

from features.gm import gm_db
from features.gm.gm_manager import _add_gm_request, REQ_DONE
from core.database import query_db


def _req_status(chat_id):
    """最近一条 gm_action 请求的状态（web 成员操作轮询用）"""
    rows = query_db(
        "SELECT id, status, result FROM web_requests WHERE type='gm_action' AND chat_id=? ORDER BY id DESC LIMIT 1",
        (chat_id,),
    )
    if not rows:
        return {"id": 0, "status": -1, "result": ""}
    r = rows[0]
    return {"id": r["id"], "status": r["status"], "result": r["result"] or ""}


def get_groups():
    """已配置群列表，直接用bot_chats真实群名"""
    groups = gm_db.get_all_groups()
    # 读取bot_chats缓存的真实群名
    real_names = {}
    try:
        rows = query_db(
            "SELECT result FROM web_requests WHERE type='gm_action' "
            "AND payload LIKE '%action\": \"bot_chats\"%' AND status=2 ORDER BY id DESC LIMIT 1"
        )
        if rows:
            import json
            # [FIX-20261024-D-05] 原 rows[0][0] 对 dict 行抛 KeyError 被吞，改为按列名取
            _r0 = rows[0]
            _result_val = _r0["result"] if isinstance(_r0, dict) else (_r0[0] if isinstance(_r0, (list, tuple)) else getattr(_r0, "result", None))
            data = json.loads(_result_val or "{}")
            for c in data.get("bot_chats", []):
                real_names[str(c["chat_id"])] = c.get("name") or str(c["chat_id"])
    except Exception:
        pass
    out = []
    for g in groups:
        g["req"] = _req_status(g["chat_id"])
        cid = str(g["chat_id"])
        if cid in real_names:
            g["name"] = real_names[cid]
        out.append(g)
    return {"groups": out}
def get_bot_chats(refresh=False):
    """Bot 所在群列表（bot 独立会话探测）。

    refresh=True → 无条件写新请求（重新探测）；
    否则有最近成功结果 → 直接返回缓存；有处理中请求 → 返回 pending；无记录 → 写请求。
    """
    if not refresh:
        rows = query_db(
            "SELECT id, status, result, updated_at FROM web_requests WHERE type='gm_action' "
            "AND payload LIKE '%\"action\": \"bot_chats\"%' ORDER BY id DESC LIMIT 1"
        )
        if rows:
            r = rows[0]
            if r["status"] == REQ_DONE:
                try:
                    data = json.loads(r["result"] or "{}")
                    if data.get("bot_chats") is not None:
                        return {
                            "ok": True,
                            "bot_chats": data["bot_chats"],
                            "ts": r["updated_at"] or "",
                        }
                except Exception:
                    pass
            if r["status"] == 0:
                return {"ok": True, "pending": True, "req_id": r["id"], "msg": "正在探测 bot 所在群…"}
    req_id = _add_gm_request("bot_chats", 0)
    return {"ok": True, "pending": True, "req_id": req_id, "msg": "正在探测 bot 所在群…"}


def save(body):
    """保存群配置（whitelist/kw/perms 数组直接传）"""
    try:
        chat_id = int(body.get("chat_id") or 0)
    except (TypeError, ValueError):
        return {"ok": False, "error": "缺少 chat_id"}
    if not chat_id:
        return {"ok": False, "error": "缺少 chat_id"}
    cfg = {
        "chat_id": chat_id,
        "name": body.get("name") or "",
        "enabled": 1 if body.get("enabled") else 0,
        "mode": body.get("mode") or "all",
        "whitelist": body.get("whitelist") or [],
        "kw_enabled": 1 if body.get("kw_enabled") else 0,
        "kw": body.get("kw") or [],
        "kw_action": body.get("kw_action") or "del",
        "flood_enabled": 1 if body.get("flood_enabled") else 0,
        "flood_n": int(body.get("flood_n") or 5),
        "flood_m": int(body.get("flood_m") or 10),
        "flood_t": int(body.get("flood_t") or 30),
        "cmds": [str(c).strip().lstrip("/").split("@")[0] for c in (body.get("cmds") or [])],
        "no_forwards": 1 if body.get("no_forwards") else 0,
        "slow_enabled": 1 if body.get("slow_enabled") else 0,
        "slow_sec": int(body.get("slow_sec") or 10),
        "perms": body.get("perms") or {},
        "set_title": body.get("set_title") or "",
        "set_desc": body.get("set_desc") or "",
        "executor": body.get("executor") or "user",
        "reply_by": body.get("reply_by") or "bot",
        "join_request": 1 if body.get("join_request") else 0,
    }
    # 名称兜底：body 未传 name 时依次取 dialogs 名 / 原配置名
    if not cfg["name"]:
        try:
            rows = query_db("SELECT chat_name FROM dialogs WHERE chat_id=?", (chat_id,))
            if rows:
                cfg["name"] = rows[0]["chat_name"]
        except Exception:
            pass
    if not cfg["name"]:
        old = gm_db.get_group(chat_id)
        if old and old.get("name"):
            cfg["name"] = old["name"]
    gm_db.save_group(cfg)
    # 命令白名单变更 → 入桥同步该群命令菜单（bot 进程消费）
    try:
        _add_gm_request("sync_cmds", chat_id, cmds=cfg.get("cmds") or [])
    except Exception:
        pass
    return {"ok": True, "chat_id": chat_id}


def delete(body):
    """移除群配置（保留日志）"""
    try:
        chat_id = int(body.get("chat_id") or 0)
    except (TypeError, ValueError):
        return {"ok": False, "error": "缺少 chat_id"}
    gm_db.delete_group(chat_id)
    return {"ok": True, "chat_id": chat_id}


def add_group(body):
    """手动添加群（chat_id 或 t.me 链接）"""
    raw = str(body.get("chat_id") or "").strip()
    name = str(body.get("name") or "").strip()
    if not raw:
        return {"ok": False, "error": "缺少群 chat_id/链接"}
    chat_id = raw
    # t.me/c/xxx 链接 → -100xxx
    if "t.me/c/" in raw:
        part = raw.rstrip("/").split("/")[-1]
        if part.isdigit():
            chat_id = "-100" + part
    try:
        chat_id = int(chat_id)
    except ValueError:
        return {"ok": False, "error": "无法解析群 ID，请使用数字 chat_id"}
    if gm_db.get_group(chat_id):
        return {"ok": False, "error": "该群已配置"}
    cfg = {
        "chat_id": chat_id,
        "name": name or str(chat_id),
        "enabled": 1,
        "mode": "all",
        "whitelist": [], "kw": [], "kw_action": "del",
        "flood_enabled": 0, "flood_n": 5, "flood_m": 10, "flood_t": 30,
        "no_forwards": 0, "slow_enabled": 0, "slow_sec": 10,
        "perms": {}, "set_title": "", "set_desc": "",
    }
    if not name:
        try:
            rows = query_db("SELECT chat_name FROM dialogs WHERE chat_id=?", (chat_id,))
            if rows:
                cfg["name"] = rows[0]["chat_name"]
        except Exception:
            pass
    gm_db.save_group(cfg)
    # 命令白名单变更 → 入桥同步该群命令菜单（bot 进程消费）
    try:
        _add_gm_request("sync_cmds", chat_id, cmds=cfg.get("cmds") or [])
    except Exception:
        pass
    return {"ok": True, "chat_id": chat_id}


def join_chat(body):
    """通过邀请链接/公开链接加入群（入桥，bot 消费执行并自动加入管理）"""
    link = str(body.get("link") or "").strip()
    if not link:
        return {"ok": False, "error": "缺少邀请链接"}
    req_id = _add_gm_request("join_chat", 0, link=link)
    return {"ok": True, "req_id": req_id}


def get_logs(body=None):
    """自动管理日志（分页）"""
    page = int((body or {}).get("page") or 1)
    page_size = int((body or {}).get("page_size") or 20)
    return gm_db.get_logs(page=page, page_size=page_size)


def clear_logs(body=None):
    """清空全部自动管理日志"""
    gm_db.clear_logs()
    return {"ok": True}


def set_bot_name(body):
    """设置机器人显示名称（Bot API setMyName，bot 进程执行）"""
    name = str((body or {}).get("name") or "").strip()
    if not name:
        return {"ok": False, "error": "缺少名称"}
    req_id = _add_gm_request("set_bot_name", 0, name=name)
    return {"ok": True, "req_id": req_id}


def set_user_name(body):
    """设置用户账号（本人）显示名称（用户会话 UpdateProfile 执行）"""
    name = str((body or {}).get("name") or "").strip()
    if not name:
        return {"ok": False, "error": "缺少名称"}
    req_id = _add_gm_request("set_user_name", 0, name=name)
    return {"ok": True, "req_id": req_id}


def get_request(req_id):
    """查询 gm_action 请求状态（web 轮询用）"""
    rows = query_db("SELECT id, status, result FROM web_requests WHERE id=?", (int(req_id),))
    if not rows:
        return {"id": req_id, "status": -1, "result": "不存在"}
    r = rows[0]
    return {"id": r["id"], "status": r["status"], "result": r["result"] or ""}
