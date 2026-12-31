#openbot\core\config_manager.py
"""
【配置管理器】对外接口保持不变（类名 / get / set / reset_to_template），
内核从 .env 换成 core.config_store（config.json）。

迁移策略：
    1) 已有 data/config/openbot.json  → 直接用它；
    2) 没有 config.json、但有 .env   → 一次性把 .env 的非空值导入 config.json（.env 原文件保留不动）；
    3) 两个都没有                     → 不写任何文件，启动层会进 SETUP 网页向导。
"""
import logging
import os
from typing import Any, Optional

from core.config_store import ConfigStore, DEFAULTS

logger = logging.getLogger(__name__)


class ConfigManager:
    def __init__(self, env_path: str = ".env"):
        self.env_path = env_path
        self.store = ConfigStore()
        # 老部署无感迁移：config.json 不存在时才尝试读 .env
        self.migrated = False
        if not self.store.exists():
            try:
                self.migrated = self.store.bootstrap_from_env(env_path)
            except Exception as e:
                logger.warning(f"⚠️ .env → config.json 迁移异常（不阻塞启动）: {e}")
        # 完整生效值（默认值 + 差异值）
        self.config = self.store.read_merged()
        # 统一回写 os.environ：全仓 os.getenv("XXX") 无需改动
        try:
            self.store.apply_environ()
        except Exception as e:
            logger.warning(f"⚠️ 配置回写环境变量失败: {e}")

    # ---------------- 读 ----------------
    def get(self, key: str, default: Optional[Any] = None) -> Any:
        """获取配置项（优先 os.environ，其次 config.json 合并值）"""
        return os.getenv(key, self.config.get(key, default))

    def is_ready(self) -> bool:
        return self.store.is_ready()

    def missing_required(self) -> list:
        return self.store.missing_required()

    # ---------------- 写 ----------------
    def set(self, key: str, value: str) -> None:
        """设置配置项并写入 config.json（敏感键值不落日志）"""
        res = self.store.save({key: value})
        if not res.get("ok"):
            raise ValueError(f"配置写入被拒绝（{key}）: {res.get('errors')}")
        self.config = self.store.read_merged()

    def set_many(self, values: dict) -> dict:
        res = self.store.save(values)
        if res.get("ok"):
            self.config = self.store.read_merged()
        return res

    def reset_to_template(self) -> bool:
        """语义已改：不再用模板覆盖配置，而是把 bootstrap.done 置 false 进 SETUP。
        值、数据、session 一律不动，只让"下次启动"回到网页配置向导。"""
        try:
            self.store.enter_setup()
            return True
        except Exception as e:
            logger.error(f"❌ 进入 SETUP 失败: {e}")
            return False

    # ---------------- 兼容旧调用 ----------------
    def _load_env(self) -> dict:
        """保留方法名（老代码可能引用）：返回 .env 解析结果，仅作迁移来源。"""
        try:
            from dotenv import dotenv_values
            return dict(dotenv_values(self.env_path)) if os.path.exists(self.env_path) else {}
        except Exception:
            return {}


def defaults_snapshot() -> dict:
    """给页面/工具用的默认值快照"""
    return dict(DEFAULTS)
