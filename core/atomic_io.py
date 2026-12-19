# openbot\core\atomic_io.py
"""
[FIX-20261212-R4] 统一的原子写文件。

原来的写法是 `open(path, "w")` 直接覆盖：
  - 写到一半进程被杀 / 断电 / 容器被 stop → 文件只剩半截；
  - .env 被写空 → 启动时 validator 判"配置缺失" → reset_to_template() 用模板覆盖，
    token / api_hash 直接丢，要重新 /mtlogin；
  - 权限 JSON、投稿 JSON、记忆 JSON 同理，坏了就等于功能失效。

原子写的做法：同目录写临时文件 → fsync 落盘 → os.replace 原子替换。
replace 在同一文件系统上是原子的，任何时刻读到的要么是旧内容、要么是新内容，不会是半截。

注意：本模块只依赖标准库，core / features 都可以直接用，不引入循环 import。
"""
import os
import tempfile


def atomic_write_text(path, text, encoding="utf-8"):
    """原子写文本文件。失败时保留原文件不动，异常向上抛给调用方决定怎么处理。"""
    data = text.encode(encoding)
    atomic_write_bytes(path, data)


def atomic_write_bytes(path, data):
    """原子写二进制文件（同目录临时文件 + fsync + os.replace）。"""
    path = os.path.abspath(path)
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(prefix=".tmp-", suffix=".part", dir=directory)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            try:
                os.fsync(f.fileno())
            except (OSError, ValueError):
                # 某些文件系统/容器不支持 fsync，忽略即可
                pass
        # 尽量保留原文件权限（.env 这类 0600 的配置）
        try:
            if os.path.exists(path):
                os.chmod(tmp_path, os.stat(path).st_mode)
        except Exception:
            pass
        os.replace(tmp_path, path)
    except Exception:
        try:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
        except Exception:
            pass
        raise
