# openbot\features\admin\logic_admin.py
"""
【Admin Web 逻辑】权限管理页数据层（单进程内运行，bot 与 web 同进程：
配置存在 data/admin_permissions.json，bot 进程通过 core.permission 实时读取）

接口：
  get_perms()       → 超管/管理员列表（.env 合并展示 + 从 look.db 反查姓名）+ 命令权限矩阵 + 全量命令清单
  save_perms(body)  → 保存超管/管理员/矩阵（owners/admins 写 web 部分，.env 不受影响）
  search_contacts(q) → 按姓名/用户名搜索聊天记录中的好友（look.db dialogs 表 chat_type='用户'）
"""
import logging

logger = logging.getLogger(__name__)

from core.permission import load_perms, save_perms as core_save_perms, collect_commands


def _look_db():
    """look.db 查询工具（容错：库/表不存在返回空，不阻塞 7777）"""
    try:
        from core.database import query_db
        return query_db
    except Exception:
        return None


def _parse_env_ids(raw):
    if not raw:
        return set()
    try:
        return {int(x.strip()) for x in str(raw).split(",") if x.strip()}
    except (ValueError, TypeError):
        return set()


def _env_config():
    """web 子进程读取 .env（ADMIN_ID/ADMIN_LIST 合并展示用）"""
    try:
        from core.config_manager import ConfigManager
        return ConfigManager(".env")
    except Exception:
        return None


def _resolve_names(ids):
    """从 look.db dialogs 表反查 id → (姓名, username)；查不到则回退为 None"""
    if not ids:
        return {}
    q = _look_db()
    if q is None:
        return {}
    out = {}
    try:
        rows = q(
            "SELECT chat_id, chat_name, username FROM dialogs WHERE chat_id IN (%s)"
            % ",".join("?" * len(ids)),
            list(ids),
        )
        for r in rows:
            d = dict(r)
            cid = int(d.get("chat_id"))
            name = d.get("chat_name") or ""
            # 收藏夹条目即本人账号（Telethon is_self 识别），显示"（本人）"
            if name == "收藏夹 (Saved Messages)":
                name = "（本人）"
            out[cid] = (name, d.get("username") or "")
    except Exception:
        pass
    return out


def search_contacts(q):
    """按姓名/用户名搜索聊天记录中的私聊好友（dialogs 表 chat_type='用户'）"""
    q = (q or "").strip()
    if not q:
        return []
    dbq = _look_db()
    if dbq is None:
        return []
    try:
        like = f"%{q}%"
        rows = dbq(
            "SELECT chat_id, chat_name, username FROM dialogs "
            "WHERE chat_type='用户' AND (chat_name LIKE ? OR username LIKE ?) "
            "ORDER BY chat_name LIMIT 15",
            (like, like),
        )
        out = []
        for r in rows:
            d = dict(r)
            out.append({
                "id": int(d.get("chat_id")),
                "name": d.get("chat_name") or "",
                "username": d.get("username") or "",
            })
        return out
    except Exception as e:
        logger.warning(f"⚠️ 好友搜索失败: {e}")
        return []


def get_perms():
    perms = load_perms() or {}
    owners_web = {int(x) for x in (perms.get("owners") or []) if str(x).lstrip("-").isdigit()}
    admins_web = {int(x) for x in (perms.get("admins") or []) if str(x).lstrip("-").isdigit()}
    cmds = perms.get("cmds") or {}

    config = _env_config()
    owners_env = _parse_env_ids(config.get("ADMIN_ID")) if config else set()
    admins_env = _parse_env_ids(config.get("ADMIN_LIST")) if config else set()

    # 默认登录账户（ADMIN_ID）＝ 超级管理员本人，永久保留、不可移除
    protected = set(owners_env)

    owners_ids = sorted(owners_env | owners_web)
    admins_ids = sorted(admins_env | admins_web)
    names = _resolve_names(set(owners_ids) | set(admins_ids))

    def _wrap(ids, web_set):
        out = []
        for x in ids:
            n, u = names.get(x, ("", ""))
            out.append({
                "id": x,
                "name": n,
                "username": u,
                "src": "web" if (x in web_set and x not in protected) else "env",
                "protected": bool(x in protected),
            })
        return out

    return {
        "owners": _wrap(owners_ids, owners_web),
        "admins": _wrap(admins_ids, admins_web),
        "cmds": cmds,
        "cmd_list": collect_commands(),
    }


def save_perms(body):
    """保存 web 配置 + 处理 .env 来源条目的移除。

    body: {owners:[id], admins:[id], cmds:{...}, env_remove:{owners:[], admins:[]}}
      - 默认登录账户（ADMIN_ID）是超级管理员本人，永远保留，不可移除
      - 移除 .env 的 ADMIN_LIST 项 → 直接从配置删掉（写 data/config/openbot.json，立即生效）
      - .env 里的 id 不再重复写进 admin_permissions.json（一个 id 只有一个来源）
    """
    try:
        owners = [int(x) for x in (body.get("owners") or []) if str(x).lstrip("-").isdigit()]
        admins = [int(x) for x in (body.get("admins") or []) if str(x).lstrip("-").isdigit()]
    except Exception:
        return {"error": "owners/admins 必须是数字 ID 列表"}
    cmds = body.get("cmds") or {}
    if not isinstance(cmds, dict):
        return {"error": "cmds 格式错误"}

    env_remove = body.get("env_remove") or {}
    rm_owners = [int(x) for x in (env_remove.get("owners") or []) if str(x).lstrip("-").isdigit()]
    rm_admins = [int(x) for x in (env_remove.get("admins") or []) if str(x).lstrip("-").isdigit()]

    from core.config_store import ConfigStore
    st = ConfigStore()
    cur = st.read_merged()
    admin_ids = _parse_env_ids(cur.get("ADMIN_ID"))
    keep_admins = _parse_env_ids(cur.get("ADMIN_LIST"))
    changes = {}

    if rm_owners and (set(rm_owners) & admin_ids):
        return {"error": "「默认登录账户」是超级管理员本人，不可移除"}
    if rm_owners:
        return {"error": "该超管来自配置文件 ADMIN_ID，无法在这里移除"}

    if rm_admins:
        keep_admins = keep_admins - set(rm_admins)
        changes["ADMIN_LIST"] = ",".join(str(x) for x in sorted(keep_admins))

    # 至少保留一个管理员，否则下次启动校验不过
    if not (admin_ids or keep_admins or owners or admins):
        return {"error": "至少要保留一个管理员"}

    if changes:
        r = st.save(changes)
        if not r.get("ok"):
            return {"error": "写配置失败：" + str(r.get("errors") or r)}

    # 清理无效矩阵条目（非 / 开头的命令丢弃）
    clean = {}
    for k, v in cmds.items():
        if not str(k).startswith("/"):
            continue
        clean[str(k)] = {
            "owner": bool(v.get("owner")),
            "admin": bool(v.get("admin")),
            "user": bool(v.get("user")),
        }

    # 一个 id 只有一个来源：.env 里的 id 不重复塞进 json
    owners = [x for x in owners if x not in admin_ids]
    admins = [x for x in admins if x not in keep_admins]

    data = core_save_perms(owners, admins, clean)
    return {
        "ok": True,
        "owners": data.get("owners", []),
        "admins": data.get("admins", []),
        "env_removed": {"owners": rm_owners, "admins": rm_admins},
        "msg": "已保存：权限配置已写入；被移除的 .env 管理员已同步写回配置，立即生效",
    }
