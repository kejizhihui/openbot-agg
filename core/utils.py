# openbot\core\utils.py
import re
import asyncio
import logging

logger = logging.getLogger(__name__)

# 全局后台任务集合：防止 create_task() 返回的 Task 被 GC 回收
BACKGROUND_TASKS = set()

# [FIX-20261205-P-01] 权限回退告警节流：同一回退原因只打一次，避免每条消息刷屏
_FALLBACK_WARNED = set()


def _warn_fallback_once(tag, err):
    """权限模块不可用而走 .env 回退时告警一次（不抛出、不影响返回值）。"""
    if tag in _FALLBACK_WARNED:
        return
    _FALLBACK_WARNED.add(tag)
    logger.warning(
        f"⚠️ 权限判定走 .env 回退（{tag}）：{type(err).__name__}: {err}；"
        f"web 上配置的超管/管理员本次不会被识别，请检查 core.permission 是否可用"
    )


def create_task_safe(coro, name=None):
    """安全创建后台任务：自动存到全局集合，跑完自动移除，防止被GC回收"""
    task = asyncio.create_task(coro, name=name)
    BACKGROUND_TASKS.add(task)
    task.add_done_callback(BACKGROUND_TASKS.discard)
    return task

def is_valid_phone(phone: str) -> bool:
    """校验手机号格式（E.164 标准）"""
    pattern = r"^\+[1-9]\d{1,14}$"
    return re.match(pattern, phone) is not None

def is_owner(user_id: int, config) -> bool:
    """超级管理员（所有者）判定：.env ADMIN_ID ∪ web 配置 owners"""
    try:
        from core.permission import is_owner as _is_owner
        return _is_owner(user_id, config)
    except Exception as e:
        # [FIX-20261205-P-01] 回退分支必须留痕：旧逻辑只认 .env，web 上添加的 owners 会被无视，
        #   静默降级会导致"明明是超管却被拒"。仅告警一次（节流），不影响判定结果。
        _warn_fallback_once("is_owner", e)
        # 权限模块不可用时回退：仅 .env ADMIN_ID
        user_id_str = str(user_id).strip()
        admin_id = config.get("ADMIN_ID") if config else None
        if admin_id:
            for x in str(admin_id).split(","):
                if x.strip() == user_id_str:
                    return True
        return False

def is_admin(user_id: int, config) -> bool:
    """
    核心权限校验：判断用户是否为管理员（owner 或 admin）
    数据源：.env（ADMIN_ID / ADMIN_LIST）+ download/admin_permissions.json（web 配置超管/管理员）
    """
    try:
        from core.permission import is_admin_user
        return is_admin_user(user_id, config)
    except Exception as e:
        # [FIX-20261205-P-01] 原来是 except: pass 静默降级，这里补一次告警
        _warn_fallback_once("is_admin", e)
    # 权限模块不可用时回退：旧逻辑（仅 .env）
    user_id_str = str(user_id).strip()

    # 1. 检查单个 ADMIN_ID（兼容逗号分隔多值）
    admin_id = config.get("ADMIN_ID") if config else None
    if admin_id:
        for x in str(admin_id).split(","):
            if x.strip() == user_id_str:
                return True

    # 2. 检查 ADMIN_LIST（逗号分隔的多个 ID）
    admin_list_str = config.get("ADMIN_LIST") if config else None
    if admin_list_str:
        admin_list = [x.strip() for x in str(admin_list_str).split(",") if x.strip()]
        if user_id_str in admin_list:
            return True

    # 都不匹配
    if not admin_id and not admin_list_str:
        logger.warning(f"⚠️ 未配置 ADMIN_ID/ADMIN_LIST，拦截来自 {user_id} 的访问")
    return False


def is_banned(user_id: int, config) -> bool:
    """
    全局拉黑判定：读取 BAN_LIST（逗号分隔的用户 ID）。
    被拉黑用户的一切交互（命令/文本）都会被 /gban 拦截器静默忽略（bot 不理他）。
    """
    user_id_str = str(user_id).strip()
    ban_list_str = config.get("BAN_LIST")
    if ban_list_str:
        ban_list = [x.strip() for x in str(ban_list_str).split(",") if x.strip()]
        return user_id_str in ban_list
    return False
