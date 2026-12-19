# openbot\core\permission.py
"""
【core 权限核心】（系统层：所有命令执行前的权限限制）

三档权限：
  owner 所有者（超级管理员）—— .env ADMIN_ID ∪ web 配置 owners
  admin 普通管理员          —— .env ADMIN_LIST ∪ web 配置 admins（/add_admin 添加）
  user  其它用户

数据源：
  1. .env：ADMIN_ID / ADMIN_LIST（兼容历史配置，仍生效）
  2. download/admin_permissions.json：web 管理页配置（超管列表 + 命令权限矩阵）

职责：
  - load/save 权限配置（mtime 缓存，web 保存后 bot 最多 5 秒内感知）
  - is_owner / get_owners / get_admins / user_level / can_use_command
  - PermGuardHandler：命令执行前全局拦截（group=-1，先于所有命令 handler）
    矩阵未授权 → 回复"无权限"并 raise ApplicationHandlerStop 终止分发

矩阵规则：
  cmds: {"/cmd": {"owner": bool, "admin": bool, "user": bool}}
  命令不在矩阵（新命令/未配置）→ 默认仅 owner 可用（安全）
"""
import json
import logging
import os
import re  # [FIX-20261024-A-18] 移置顶（原 L210 在 for 循环体内）

from core.atomic_io import atomic_write_text

from telegram import Update
from telegram.ext import BaseHandler, ContextTypes, ApplicationHandlerStop

logger = logging.getLogger(__name__)

# ===================== 配置读写 =====================
PERM_FILE_NAME = "admin_permissions.json"
_cache = {"data": None, "mtime": 0.0}


def _perm_path():
    from core.database import DATA_DIR
    return os.path.join(DATA_DIR, PERM_FILE_NAME)


def load_perms(force=False):
    """读取权限配置（mtime 缓存：web 保存后最多感知一次读取间隔）"""
    p = _perm_path()
    try:
        m = os.path.getmtime(p)
        if force or not _cache["data"] or m != _cache["mtime"]:
            with open(p, "r", encoding="utf-8") as f:
                data = json.load(f)
            _cache["data"] = data
            _cache["mtime"] = m
        return _cache["data"]
    except FileNotFoundError:
        _cache["data"] = None
        return None
    except Exception as e:
        logger.warning(f"⚠️ 权限配置读取失败: {e}")
        return _cache["data"] or None


def save_perms(owners, admins, cmds):
    """保存权限配置（owners/admins: int 列表；cmds: {cmd: {owner,admin,user}}）"""
    p = _perm_path()
    os.makedirs(os.path.dirname(p), exist_ok=True)
    data = {
        "owners": [int(x) for x in (owners or [])],
        "admins": [int(x) for x in (admins or [])],
        "cmds": cmds or {},
    }
    # [FIX-20261212-R4] 原子写：权限 JSON 写半截会导致下次启动权限全丢/回退默认
    atomic_write_text(p, json.dumps(data, ensure_ascii=False, indent=2))
    load_perms(force=True)
    logger.info(f"💾 权限配置已保存: {p}")
    return data


# ===================== 默认矩阵（首次启动自动生成） =====================
DANGER_CMDS = {
    "/czbot", "/add_admin", "/remove_admin",
    "/dls", "/dl_stop", "/dl_continue", "/dl_no", "/dl_clear",
    "/add_plugin", "/reload_plugins", "/mtlogin",
}
USER_OK_CMDS = {"/start", "/ping", "/id", "/help", "/admins", "/groupinfo"}


def build_default_cmds(cmd_list):
    """按命令清单生成默认矩阵：owner 全开；admin 除危险命令外全开；user 仅白名单"""
    cmds = {}
    for m in cmd_list:
        cmd = m["cmd"]
        cmds[cmd] = {
            "owner": True,
            "admin": cmd not in DANGER_CMDS,
            "user": cmd in USER_OK_CMDS,
        }
    return cmds


def ensure_default_perms():
    """首次启动（无配置文件）时生成默认权限矩阵并落盘，避免"全部命令仅 owner"锁死普通用户"""
    if load_perms() is not None:
        return False
    try:
        owners = []
        admins = []
        cmds = build_default_cmds(collect_commands())
        save_perms(owners, admins, cmds)
        logger.info("📄 未发现权限配置，已自动生成默认权限矩阵（%d 条命令）", len(cmds))
        return True
    except Exception as e:
        logger.warning(f"⚠️ 默认权限矩阵生成失败: {e}")
        return False


# ===================== 档次判定 =====================
def _parse_ids(raw):
    """把 .env 里的逗号分隔 ID 串解析为 int 集合"""
    if not raw:
        return set()
    try:
        return {int(x.strip()) for x in str(raw).split(",") if x.strip()}
    except (ValueError, TypeError):
        return set()


def get_owners(config):
    """.env ADMIN_ID（兼容逗号多值）∪ web 配置 owners"""
    ids = _parse_ids(config.get("ADMIN_ID")) if config else set()
    perms = load_perms()
    if perms:
        ids |= {int(x) for x in (perms.get("owners") or []) if str(x).isdigit()}
    return ids


def get_admins(config):
    """.env ADMIN_LIST ∪ web 配置 admins（不含 owner）"""
    ids = _parse_ids(config.get("ADMIN_LIST")) if config else set()
    perms = load_perms()
    if perms:
        ids |= {int(x) for x in (perms.get("admins") or []) if str(x).isdigit()}
    ids -= get_owners(config)
    return ids


def user_level(user_id, config):
    """返回 owner / admin / user"""
    if user_id in get_owners(config):
        return "owner"
    if user_id in get_admins(config):
        return "admin"
    return "user"


def is_owner(user_id, config):
    return user_level(user_id, config) == "owner"


def is_admin_user(user_id, config):
    """owner 或 admin（与 core.utils.is_admin 语义一致，内部供各插件软校验）"""
    return user_level(user_id, config) in ("owner", "admin")


def _norm_cmd(cmd):
    """/ping@bot → /ping；去掉前导空白"""
    cmd = str(cmd or "").strip()
    if cmd.startswith("/"):
        cmd = "/" + cmd[1:].split("@")[0]
    return cmd


def can_use_command(cmd, user_id, config):
    """权限矩阵判定：命令对当前用户是否放行。
    - 命令未配置 → 默认仅 owner（安全）
    - 配置了 → 按用户档次查对应列"""
    cmd = _norm_cmd(cmd)
    if not cmd or not cmd.startswith("/"):
        return True  # 非命令不拦
    lv = user_level(user_id, config)
    perms = load_perms() or {}
    entry = (perms.get("cmds") or {}).get(cmd)
    if not entry:
        return lv == "owner"
    return bool(entry.get(lv, False))


# ===================== 命令清单（web 矩阵用） =====================
def collect_commands():
    """扫 features/*/help.txt + tmp_plugins/*/help.txt 构建全量命令清单（web 权限矩阵渲染用，不依赖 bot 进程）
    返回 [{"cmd": "/ping", "plugin": "basic", "desc": "..."}]，按插件目录排序。
    临时插件（tmp_plugins/）的命令也纳入，保证 /admin 矩阵能显示并分配权限。"""
    from core.command_registry import _PROJECT_ROOT
    result = []
    seen = set()
    for base in ("features", "tmp_plugins"):
        base_dir = os.path.join(_PROJECT_ROOT, base)
        if not os.path.isdir(base_dir):
            continue
        for root, _dirs, files in os.walk(base_dir):
            if "__pycache__" in root:
                continue
            if "help.txt" not in files:
                continue
            plugin = os.path.relpath(root, base_dir).replace(os.path.sep, "/")
            try:
                with open(os.path.join(root, "help.txt"), encoding="utf-8") as f:
                    for line in f:
                        line = line.strip()
                        # [FIX-20261024-A-18] 已删除循环体内 import re（顶部已 import）
                        m = re.match(r"^/([A-Za-z0-9_]+)\b(?:\s*[^\s-][^-]*?)?\s*-\s*(.+)$", line)
                        if not m:
                            continue
                        cmd, desc = "/" + m.group(1), m.group(2).strip()
                        if cmd not in seen:
                            seen.add(cmd)
                            result.append({"cmd": cmd, "plugin": plugin, "desc": desc[:120]})
            except Exception:
                continue
    return result


# ===================== 全局权限网关 =====================
class PermGuardHandler(BaseHandler):
    """命令权限拦截器（group=-2，先拦截，先于所有命令执行）：
    - 非命令文本不匹配（返回 None）
    - 命令 + 矩阵未授权 → 匹配（返回 True）→ 回复"无权限"并终止后续分发
    - 命令 + 矩阵授权 → 不匹配（返回 None），命令正常执行
    与 BanGuard（拉黑）同组：BanGuard 先注册先拦截，本守卫只负责矩阵。"""

    handler_group = -2  # plugin_scanner 重挂时按此组挂载（-2=先拦截，命令在 -1）

    def __init__(self, manager):
        self._manager = manager
        super().__init__(callback=self._deny)  # block=True：ApplicationHandlerStop 同步传播

    async def _deny(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        cmd = ""
        try:
            cmd = (update.message.text or "").strip().split()[0].split("@")[0]
        except Exception:
            pass
        try:
            await update.message.reply_text(
                f"🔒 无权限使用 {cmd}：请在 Web 管理页为该用户分配此命令权限"
            )
        except Exception:
            pass
        raise ApplicationHandlerStop

    def check_update(self, update):
        msg = update.effective_message
        if not msg or not msg.text:
            return None
        text = msg.text.strip()
        if not text.startswith("/"):
            return None
        user = update.effective_user
        m = self._manager
        if not user or not m or not m.config:
            return None
        cmd = text.split()[0].split("@")[0]
        if can_use_command(cmd, user.id, m.config):
            return None
        logger.info(f"🔒 权限拦截: user={user.id} cmd={cmd}")
        return True
