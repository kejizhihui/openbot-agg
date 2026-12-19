# -*- coding: utf-8 -*-
"""
【devverify 能力扫描器】自动读懂整个项目
==========================================
扫描 features/ 和 tmp_plugins/ 的所有插件，提取：
  - 插件名、类型（features 正式 / tmp 临时）
  - 注册的命令（解析 CommandHandler("cmd")）
  - 插件描述（源码 docstring / README / help.txt）
生成 data/devverify_capabilities.json 能力清单。

新插件（含临时插件）加入后，调用 scan_capabilities() 重新扫描即可自动感知。
AI 通过 get_project_capabilities / scan_capabilities 工具查询，从而能指挥任何插件。
"""
import os
import re
import json
import logging
from datetime import datetime

logger = logging.getLogger(__name__)

# 项目根（features/devverify/ 的上级上级）
_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def _cap_file():
    return os.path.join(_PROJECT_ROOT, "data", "devverify_capabilities.json")


def _extract_commands(code: str):
    """从插件源码提取注册的命令名（CommandHandler("cmd", ...)）"""
    cmds = set()
    for m in re.finditer(r'CommandHandler\(\s*["\']([a-zA-Z0-9_]+)["\']', code):
        cmds.add(m.group(1))
    return sorted(cmds)


def _extract_desc(code: str):
    """提取插件 docstring 首行作为描述"""
    m = re.search(r'"""\s*(.*?)\s*"""', code, re.DOTALL)
    if m:
        return m.group(1).strip().split("\n")[0][:120]
    return ""


def _scan_dir(plugins_root, ptype: str):
    """扫描一个插件目录，返回 {插件名: 信息}"""
    plugins = {}
    if not os.path.isdir(plugins_root):
        return plugins
    for name in sorted(os.listdir(plugins_root)):
        d = os.path.join(plugins_root, name)
        if not os.path.isdir(d) or name.startswith(".") or name.startswith("__"):
            continue
        info = {"type": ptype, "commands": [], "desc": "", "help": ""}
        # 主文件：plugin.py 优先，其次 __init__.py
        py = os.path.join(d, "plugin.py")
        if not os.path.exists(py):
            py = os.path.join(d, "__init__.py")
        if os.path.exists(py):
            try:
                # [FIX-20261024-C-14] open() 改 with 防句柄泄漏
                with open(py, encoding="utf-8") as f:
                    code = f.read()
                info["commands"] = _extract_commands(code)
                info["desc"] = _extract_desc(code)
            except Exception as e:
                logger.warning("读插件 %s 失败: %s", name, e)
        # help.txt
        ht = os.path.join(d, "help.txt")
        if os.path.exists(ht):
            try:
                with open(ht, encoding="utf-8") as f:
                    info["help"] = f.read()[:500]
            except Exception:
                pass
        # README.md 兜底描述
        if not info["desc"]:
            rd = os.path.join(d, "README.md")
            if os.path.exists(rd):
                try:
                    with open(rd, encoding="utf-8") as f:
                        info["desc"] = f.readline().strip()[:120]
                except Exception:
                    pass
        plugins[name] = info
    return plugins


def _merge_plugin_map(result):
    """用 core.command_registry.PLUGIN_MAP 的权威命令集补充各插件 commands。

    插件启动时 register_handler 已把所有命令自动提取进 PLUGIN_MAP[key]['cmds']，
    比正则解析 plugin.py 更准更全。key 形如 'admin.help_manager'（模块路径），
    映射到 features 下的插件目录名（admin）。"""
    try:
        from core import command_registry as cr
        pm = cr.get_plugin_map()
        if not pm:
            return result
        for key, data in pm.items():
            if not isinstance(data, dict):
                continue
            cmds = {str(c).lstrip("/") for c in (data.get("cmds") or set())}
            cmds.discard("")
            if not cmds:
                continue
            plugin_name = key.split(".")[0]  # 模块路径首段 = 插件目录名
            for bucket in ("features", "tmp_plugins"):
                if plugin_name in result.get(bucket, {}):
                    existing = set(result[bucket][plugin_name].get("commands", []))
                    existing.update(cmds)
                    result[bucket][plugin_name]["commands"] = sorted(existing)
                    break
    except Exception as e:
        logger.warning("合并 PLUGIN_MAP 命令失败: %s", e)
    return result


def scan_capabilities(manager=None):
    """扫描整个项目能力，写入清单并返回"""
    result = {
        "features": _scan_dir(os.path.join(_PROJECT_ROOT, "features"), "features"),
        "tmp_plugins": _scan_dir(os.path.join(_PROJECT_ROOT, "tmp_plugins"), "tmp"),
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    result = _merge_plugin_map(result)
    cf = _cap_file()
    try:
        os.makedirs(os.path.dirname(cf), exist_ok=True)
        with open(cf, "w", encoding="utf-8") as f:
            json.dump(result, f, ensure_ascii=False, indent=2)
        logger.info("✅ 能力扫描完成：features=%d 个，tmp_plugins=%d 个 → %s",
                    len(result["features"]), len(result["tmp_plugins"]), cf)
    except Exception as e:
        logger.error("写能力清单失败: %s", e)
    return result


def get_capabilities():
    """读取能力清单（无缓存则扫描；有缓存但目录有变更则自动重扫，确保 AI 永远感知最新插件）"""
    cf = _cap_file()
    if os.path.exists(cf):
        # 自动感知：若 features/ 或 tmp_plugins/ 下任一文件比缓存新，说明有新插件/变更 → 自动重扫
        try:
            cache_mtime = os.path.getmtime(cf)
            stale = False
            for d in (os.path.join(_PROJECT_ROOT, "features"),
                      os.path.join(_PROJECT_ROOT, "tmp_plugins")):
                if not os.path.isdir(d):
                    continue
                newest = 0
                for root, _, files in os.walk(d):
                    for f in files:
                        newest = max(newest, os.path.getmtime(os.path.join(root, f)))
                if newest > cache_mtime:
                    stale = True
                    break
            if stale:
                logger.info("🔁 检测到项目插件变更，自动重新扫描能力清单")
                return scan_capabilities()
        except Exception:
            pass
        try:
            with open(cf, encoding="utf-8") as f:
                return json.load(f)
        except Exception as e:
            logger.warning("读能力清单失败，重新扫描: %s", e)
    return scan_capabilities()
