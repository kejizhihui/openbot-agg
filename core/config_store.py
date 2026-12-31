#openbot\core\config_store.py
"""
【配置存储】config.json 取代 .env 的内核。

为什么要它：
    .env 只能靠改文件 + 重启，手机上改不了、改错没校验、模板恢复会丢 token。
    改成 config.json 之后：第一次用网页 SETUP 设，之后在 /mtlogin「账户配置」和 /aimodel 改，
    默认值随镜像走（config.default.json），实际文件只存"跟默认不一样的差异值"。

文件位置：
    /app/config.default.json           —— 随镜像发布，全量默认值 + 字段元数据（只读）
    /app/data/config/openbot.json      —— 运行时生成，只存差异值 + bootstrap 状态
    /app/data/config/openbot.json.bak-<时间戳> —— 每次写入前的快照，保留最近 10 份

设计要点：
    1) 原子写（core.atomic_io），写坏不会让配置变半截；
    2) 读出来的合并值统一回写 os.environ —— 全仓 os.getenv("XXX") 一行都不用改；
    3) 读坏（JSON 解析失败）自动回退最近一份能用的快照，并打出警告；
    4) 缺必填 = 进 SETUP 模式，不崩、不重置、不清数据。
"""
import glob
import json
import logging
import os
import re
import time

from core.atomic_io import atomic_write_text

logger = logging.getLogger(__name__)

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEF_PATH = os.path.join(BASE_DIR, "config.default.json")
CFG_DIR = os.path.join(BASE_DIR, "data", "config")
CFG_PATH = os.path.join(CFG_DIR, "openbot.json")
BAK_KEEP = int(os.getenv("CFG_BAK_KEEP", "10"))
_ALLOW_CACHE = None


def _load_default_doc() -> dict:
    try:
        with open(DEF_PATH, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:
        logger.error(f"❌ 读取配置默认值表失败（{DEF_PATH}）: {e}")
        return {"fields": [], "groups": []}


_DOC = _load_default_doc()
FIELDS = _DOC.get("fields") or []
GROUPS = _DOC.get("groups") or []
ALLOW_KEYS = {f.get("key") for f in FIELDS if f.get("key")}
DEFAULTS = {f["key"]: str(f.get("default", "") or "") for f in FIELDS if f.get("key")}
FIELD_MAP = {f["key"]: f for f in FIELDS if f.get("key")}
REQUIRED_KEYS = [f["key"] for f in FIELDS if f.get("key") and f.get("required")]


def _bool_ok(v: str) -> bool:
    return v.strip().lower() in ("1", "0", "true", "false", "yes", "no", "on", "off")


def _num_ok(v: str) -> bool:
    return bool(re.fullmatch(r"-?\d+(\.\d+)?", v.strip() or ""))


def validate_values(values: dict) -> list:
    """按字段元数据校验一批待写入的键值。返回错误明细 [{"key","reason"}]。
    只做"格式"校验；跨字段依赖（ADMIN_ID 或 ADMIN_LIST 至少一个）在 missing_required 里做。"""
    errs = []
    for k, v in (values or {}).items():
        if k not in ALLOW_KEYS:
            errs.append({"key": k, "reason": "不是可配置项，拒绝写入"})
            continue
        s = "" if v is None else str(v)
        if "\n" in s or "\r" in s:
            errs.append({"key": k, "reason": "值里不能有换行"})
            continue
        f = FIELD_MAP.get(k) or {}
        t = f.get("type", "text")
        if s.strip() == "":
            continue  # 允许清空（清空 = 回到默认/不启用）
        if t == "bool" and not _bool_ok(s):
            errs.append({"key": k, "reason": "只能是 true/false/1/0"})
        elif t == "number" and not _num_ok(s):
            errs.append({"key": k, "reason": "必须是数字"})
    # 关键项往返校验（跟启动校验口径一致）
    t = (values.get("BOT_TOKEN") or "").strip()
    if "BOT_TOKEN" in values and t and ":" not in t:
        errs.append({"key": "BOT_TOKEN", "reason": "格式不对，应为 数字ID:密钥"})
    a = (values.get("API_ID") or "").strip()
    if "API_ID" in values and a and not a.isdigit():
        errs.append({"key": "API_ID", "reason": "API_ID 必须是纯数字"})
    h = (values.get("API_HASH") or "").strip()
    if "API_HASH" in values and h and len(h) != 32:
        errs.append({"key": "API_HASH", "reason": "API_HASH 应为 32 位字符串"})
    return errs


class ConfigStore:
    """config.json 的读写门面。所有方法都可重复调用，不缓存在类上。"""

    def __init__(self, path: str = CFG_PATH):
        self.path = path
        self.dir = os.path.dirname(path) or "."

    # ---------------- 读 ----------------
    def exists(self) -> bool:
        return os.path.exists(self.path)

    def _read_file(self, path: str) -> dict:
        with open(path, "r", encoding="utf-8") as f:
            doc = json.load(f)
        if not isinstance(doc, dict):
            raise ValueError("顶层不是对象")
        return doc

    def read_doc(self) -> dict:
        """读原始文档（含 bootstrap 段）。坏文件自动回退最近一份可用快照。"""
        if not self.exists():
            return {}
        try:
            return self._read_file(self.path)
        except Exception as e:
            logger.error(f"❌ 配置文件解析失败（{self.path}）: {e}，尝试回退快照")
            for bak in sorted(glob.glob(self.path + ".bak-*"), reverse=True):
                try:
                    doc = self._read_file(bak)
                    logger.warning(f"⚠️ 已回退到快照 {os.path.basename(bak)}")
                    return doc
                except Exception:
                    continue
            logger.error("❌ 所有快照都不可用，按未配置处理（会进 SETUP，数据不动）")
            return {}

    def read_values(self) -> dict:
        """实际存下来的差异值（不含默认值）"""
        doc = self.read_doc()
        v = doc.get("values") if isinstance(doc.get("values"), dict) else {}
        return {k: str(val) for k, val in v.items() if k in ALLOW_KEYS}

    def read_merged(self) -> dict:
        """默认值 + 差异值 = 完整生效值"""
        merged = dict(DEFAULTS)
        merged.update(self.read_values())
        return merged

    def get(self, key: str, default=None):
        merged = self.read_merged()
        v = merged.get(key, default)
        return v

    def is_bootstrap_done(self) -> bool:
        doc = self.read_doc()
        b = doc.get("bootstrap") or {}
        return bool(b.get("done"))

    # ---------------- 校验 ----------------
    def missing_required(self) -> list:
        """首次配置必须齐的键。管理员允许 ADMIN_ID / ADMIN_LIST / web owners 任一。"""
        merged = self.read_merged()
        miss = []
        for k in REQUIRED_KEYS:
            if k in ("ADMIN_ID",):
                continue  # 单独判
            if not (merged.get(k) or "").strip():
                miss.append(k)
        if not (merged.get("ADMIN_ID") or "").strip() and not (merged.get("ADMIN_LIST") or "").strip():
            try:
                from core.permission import load_perms
                owners = bool((load_perms() or {}).get("owners"))
            except Exception:
                owners = False
            if not owners:
                miss.append("ADMIN_ID")
        return miss

    def is_ready(self) -> bool:
        return not self.missing_required()

    # ---------------- 写 ----------------
    def _snapshot(self) -> None:
        if not self.exists():
            return
        try:
            ts = time.strftime("%Y%m%d-%H%M%S")
            dst = f"{self.path}.bak-{ts}"
            with open(self.path, "rb") as src, open(dst, "wb") as out:
                out.write(src.read())
            for old in sorted(glob.glob(self.path + ".bak-*"))[:-BAK_KEEP]:
                try:
                    os.remove(old)
                except Exception:
                    pass
        except Exception as e:
            logger.warning(f"⚠️ 配置快照写入失败（继续保存）: {e}")

    def save(self, values: dict, mark_bootstrap: bool = False) -> dict:
        """写入一批键值（只存与默认值不同的）。返回 {"ok":bool,"errors":[...],"written":[...]}"""
        errs = validate_values(values)
        if errs:
            return {"ok": False, "errors": errs, "written": []}
        cur = self.read_values()
        written = []
        for k, v in (values or {}).items():
            s = "" if v is None else str(v)
            if s != "" and s != "" and not s.strip():
                s = ""
            d = DEFAULTS.get(k, "")
            if s.strip() == "" or s == d:
                cur.pop(k, None)      # 与默认一致 → 不存
            else:
                cur[k] = s
            written.append(k)
        doc = self.read_doc()
        doc["_schema"] = 1
        doc["values"] = cur
        if mark_bootstrap or not doc.get("bootstrap"):
            doc["bootstrap"] = {"done": bool(mark_bootstrap), "at": time.strftime("%Y-%m-%d %H:%M:%S")}
        os.makedirs(self.dir, exist_ok=True)
        self._snapshot()
        atomic_write_text(self.path, json.dumps(doc, ensure_ascii=False, indent=2) + "\n")
        # 立即回写 os.environ，口令类改动马上生效
        self.apply_environ()
        logger.info(f"Config saved: {', '.join(written)}")
        return {"ok": True, "errors": [], "written": written}

    def set_one(self, key: str, value: str) -> dict:
        return self.save({key: value})

    def reset_key(self, key: str) -> dict:
        return self.save({key: DEFAULTS.get(key, "")})

    def enter_setup(self) -> dict:
        """把 bootstrap.done 置回 false（进 SETUP 修配置），数据与值都不动。"""
        doc = self.read_doc()
        doc["_schema"] = 1
        doc.setdefault("values", self.read_values())
        doc["bootstrap"] = {"done": False, "at": time.strftime("%Y-%m-%d %H:%M:%S")}
        os.makedirs(self.dir, exist_ok=True)
        self._snapshot()
        atomic_write_text(self.path, json.dumps(doc, ensure_ascii=False, indent=2) + "\n")
        logger.warning("⚠️ 已进入 SETUP 模式（bootstrap.done=false），等待网页重新配置")
        return {"ok": True}

    # ---------------- 生效 ----------------
    def apply_environ(self) -> None:
        """把合并后的完整值写进 os.environ，让全仓 os.getenv 无感使用新配置。"""
        merged = self.read_merged()
        for k, v in merged.items():
            try:
                if (v or "").strip() == "":
                    # 空值：清掉可能从容器 env 继承的旧值，避免"页面清空了但还按旧值跑"
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = str(v)
            except Exception:
                pass

    # ---------------- 老 .env 一次性迁移 ----------------
    def bootstrap_from_env(self, env_path: str) -> bool:
        """老部署迁移用：config.json 不存在、但 .env 有值时，把非空白名单值导入 config.json。
        返回 True = 已成功导入（含校验通过关键项），调用方据此跳过 SETUP。"""
        try:
            from dotenv import dotenv_values
        except Exception:
            logger.warning("⚠️ 未装 python-dotenv，无法从 .env 迁移")
            return False
        if not os.path.exists(env_path):
            return False
        try:
            raw = dict(dotenv_values(env_path))
        except Exception as e:
            logger.warning(f"⚠️ 读取 .env 失败: {e}")
            return False
        vals = {}
        for k in ALLOW_KEYS:
            v = raw.get(k)
            if v is None:
                continue
            if str(v).strip() == "":
                continue
            vals[k] = str(v).strip()
        if not vals:
            return False
        errs = validate_values(vals)
        if errs:
            logger.warning(f"⚠️ .env 迁移校验不过（{errs}），不导入，走 SETUP")
            return False
        res = self.save(vals, mark_bootstrap=True)
        if res.get("ok"):
            logger.warning(f"⚠️ 已把 .env 里的 {len(vals)} 个非空配置导入 config.json（.env 原文件未动）")
            return True
        logger.warning(f"⚠️ .env 导入失败: {res.get('errors')}")
        return False


def mask_value(key: str, value: str) -> str:
    """敏感值脱敏：只留首尾各 4 位，中间打星。"""
    s = value or ""
    if len(s) <= 10:
        return "*" * len(s)
    return s[:4] + "*" * (len(s) - 8) + s[-4:]


# ---- 配置热更新（保存后由 core.config_runtime 调用）----
def _refresh_from_env():
    """重算本模块的模块级常量（保存配置后由 core.config_runtime 调用）"""
    global BAK_KEEP
    BAK_KEEP = int(os.getenv("CFG_BAK_KEEP", "10"))

try:
    from core.config_runtime import register_refresher as _reg_cfg_rt
    _reg_cfg_rt(_refresh_from_env)
except Exception:  # pragma: no cover
    pass
