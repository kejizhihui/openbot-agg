# -*- coding: utf-8 -*-
"""AI 最底层写路径守卫 —— 硬性"只读不写"保护。

职责：任何 AI 侧的写文件动作，写入前必须先过 guard_write()。
命中受保护目录/文件（core/、features/、bootstrap/、main.py）→ 一律拒绝；
只有落在白名单目录（tmp_plugins/、ai_memory/、feed_box/、.env）才放行。
这是写死的硬限制，不靠 AI 自律；未来新增任何写工具都必须调用本守卫。
"""
import os

def project_root() -> str:
    # /app/features/devverify/path_guard.py -> /app
    return os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

def guard_write(path: str):
    """校验某个写路径是否被允许。返回 (ok: bool, err: str)。

    ok=True 表示允许写入；ok=False 表示拒绝，err 说明原因。
    """
    root = project_root().replace("\\", "/")
    p = os.path.abspath(path).replace("\\", "/")

    # 硬性受保护：AI 永远不能碰
    protected_dirs = [root + "/core", root + "/features", root + "/bootstrap"]
    protected_files = [root + "/main.py"]
    for d in protected_dirs:
        if p == d or p.startswith(d + "/"):
            return False, f"❌ 受保护目录，禁止 AI 写入：{d}"
    for f in protected_files:
        if p == f:
            return False, f"❌ 受保护文件，禁止 AI 写入：{f}"

    # 白名单：AI 只允许写这些区
    allowed_prefixes = [
        root + "/tmp_plugins",   # 临时插件开发区
        root + "/ai_memory",     # AI 记忆区
        root + "/feed_box",      # 投喂箱
        root + "/.env",          # 模型/配置切换（仅 AI_MODEL 相关，见 _switch_env_model）
    ]
    for a in allowed_prefixes:
        if p == a or p.startswith(a + "/"):
            return True, ""
    return False, f"❌ 不在允许写入区，拒绝：{p}"
