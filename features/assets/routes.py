# -*- coding: utf-8 -*-
"""【数据与插件】/assets 页面 + /api/assets/* 接口

三个根目录（都在挂载卷里，属"内容资产"而不是"参数"）：
    feed_box     投喂箱      /app/feed_box       bot 只追加写，人上传=替换
    ai_memory    知识库      /app/ai_memory      精简结论库
    tmp_plugins  临时插件    /app/tmp_plugins    上传同名即替换该插件

页面动作：浏览 / 文本预览 / 单文件下载 / 整目录打包 zip 下载 / 上传（同名=替换，
替换前自动留一份 .bak 快照放 /app/data/asset_bak，不污染原目录）。

安全：
  - 只认 ROOTS 里三个根；rel 路径禁止 ".." 与绝对路径；最终 realpath 必须仍在根内
  - 鉴权由 core.web_server 中间件统一负责（页面走 cookie，/api/* 走 Bearer/cookie）
  - 上传不依赖 python-multipart（镜像没装）：前端把文件读成 base64 走 JSON
"""
import base64
import io
import logging
import os
import re
import shutil
import threading
import time
import zipfile

from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse
from starlette.background import BackgroundTask

logger = logging.getLogger(__name__)

_HERE = os.path.dirname(os.path.abspath(__file__))
_PAGE = os.path.join(_HERE, "assets.html")

BAK_DIR = "/app/data/asset_bak"
ZIP_DIR = "/app/data/asset_zip"

ROOTS = {
    "feed_box": {"path": "/app/feed_box", "label": "投喂箱",
                 "desc": "原始投喂记录（bot 只追加，人上传=替换）"},
    "ai_memory": {"path": "/app/ai_memory", "label": "知识库",
                  "desc": "精简结论库（问题→怎么处理）"},
    "tmp_plugins": {"path": "/app/tmp_plugins", "label": "临时插件",
                    "desc": "上传同名即替换该插件，重载后生效"},
}

_TEXT_EXT = {".md", ".txt", ".json", ".py", ".log", ".csv", ".html", ".htm",
             ".yml", ".yaml", ".ini", ".conf", ".xml", ".js", ".css", ".sh"}

MAX_UPLOAD = int(float(os.getenv("ASSETS_MAX_UPLOAD_MB", "32")) * 1024 * 1024)
MAX_ZIP_TOTAL = int(float(os.getenv("ASSETS_MAX_ZIP_MB", "300")) * 1024 * 1024)
MAX_LIST = 5000                    # 列表最多返回多少条
MAX_TEXT = 2 * 1024 * 1024         # 预览最大文件

MAX_PKG_ZIP = int(float(os.getenv("ASSETS_MAX_PKG_ZIP_MB", "32")) * 1024 * 1024)
MAX_PKG_UNZIP = int(float(os.getenv("ASSETS_MAX_PKG_UNZIP_MB", "128")) * 1024 * 1024)
MAX_PKG_FILES = int(os.getenv("ASSETS_MAX_PKG_FILES", "2000"))

_REGISTERED = False
_LOCK = threading.Lock()


# ---------------------------------------------------------------- 路径安全
def _safe_rel(rel):
    """归一化相对路径；不合法返回 None"""
    rel = (rel or "").replace("\\", "/").strip()
    if rel.startswith("/"):
        return None
    parts = [p for p in rel.split("/") if p]
    for p in parts:
        if p in (".", "..") or "\x00" in p:
            return None
    return "/".join(parts)


def _resolve(root, rel):
    """(绝对路径, 错误信息)。rel 可为空=根目录本身"""
    if root not in ROOTS:
        return None, "未知目录"
    base = ROOTS[root]["path"]
    if not os.path.isdir(base):
        return None, "目录不存在：" + base
    safe = _safe_rel(rel)
    if safe is None:
        return None, "路径不合法"
    full = os.path.join(base, safe) if safe else base
    real_base = os.path.realpath(base)
    real = os.path.realpath(full)
    if not (real == real_base or real.startswith(real_base + os.sep)):
        return None, "路径越界"
    return full, ""


def _walk(base, limit=MAX_LIST):
    files = []
    total = 0
    truncated = False
    for dirpath, dirnames, filenames in os.walk(base):
        dirnames.sort()
        for fn in sorted(filenames):
            full = os.path.join(dirpath, fn)
            rel = os.path.relpath(full, base).replace(os.sep, "/")
            try:
                st = os.stat(full)
            except Exception:
                continue
            total += st.st_size
            files.append({
                "path": rel, "name": fn, "size": st.st_size,
                "mtime": st.st_mtime,
                "t": time.strftime("%Y-%m-%d %H:%M", time.localtime(st.st_mtime)),
            })
            if len(files) >= limit:
                truncated = True
                break
        if truncated:
            break
    files.sort(key=lambda x: x["mtime"], reverse=True)
    return files, total, truncated


def _prune_backups(bak_path):
    """同一文件最多留 3 份 .bak"""
    d = os.path.dirname(bak_path)
    stem = os.path.basename(bak_path).split(".bak-")[0]
    try:
        olds = sorted(f for f in os.listdir(d) if f.startswith(stem + ".bak-"))
        for f in olds[:-3]:
            try:
                os.remove(os.path.join(d, f))
            except Exception:
                pass
    except Exception:
        pass


_PKG_NAME_RE = re.compile(r"^[\w.\- ]{1,60}$", re.UNICODE)


def _safe_pkg_name(name):
    """插件包名：单段目录名，不允许 / 和 .."""
    s = (name or "").strip().replace("\\", "/").strip("/")
    if not s or "/" in s or s in (".", ".."):
        return None
    if not _PKG_NAME_RE.match(s):
        return None
    return s


def _prune_dirs(dirpath, stem):
    """同名插件包最多留 3 份整包快照"""
    try:
        olds = sorted(f for f in os.listdir(dirpath) if f.startswith(stem + ".bak-"))
        for f in olds[:-3]:
            p = os.path.join(dirpath, f)
            if os.path.isdir(p):
                shutil.rmtree(p, ignore_errors=True)
            else:
                try:
                    os.remove(p)
                except Exception:
                    pass
    except Exception:
        pass


# ---------------------------------------------------------------- 路由
def register_routes(app: FastAPI):
    global _REGISTERED
    with _LOCK:
        if _REGISTERED:
            return
        _REGISTERED = True

    @app.get("/assets")
    async def assets_page():
        return FileResponse(_PAGE)

    @app.get("/api/assets/roots")
    async def api_roots():
        out = []
        for k, v in ROOTS.items():
            base = v["path"]
            exists = os.path.isdir(base)
            cnt = 0
            size = 0
            if exists:
                files, size, _ = _walk(base)
                cnt = len(files)
            out.append({"root": k, "label": v["label"], "desc": v["desc"],
                        "path": base, "exists": exists, "count": cnt, "size": size})
        return JSONResponse({"ok": True, "roots": out})

    @app.get("/api/assets/list")
    async def api_list(root: str = "feed_box"):
        base, err = _resolve(root, "")
        if err:
            return JSONResponse({"ok": False, "error": err}, status_code=400)
        files, total, truncated = _walk(base)
        return JSONResponse({"ok": True, "root": root, "label": ROOTS[root]["label"],
                             "base": base, "count": len(files), "size": total,
                             "truncated": truncated, "files": files})

    @app.get("/api/assets/text")
    async def api_text(root: str = "feed_box", path: str = "", lines: int = 2000):
        full, err = _resolve(root, path)
        if err:
            return JSONResponse({"ok": False, "error": err}, status_code=400)
        if not os.path.isfile(full):
            return JSONResponse({"ok": False, "error": "不是文件"}, status_code=400)
        ext = os.path.splitext(full)[1].lower()
        if ext and ext not in _TEXT_EXT:
            return JSONResponse({"ok": False, "error": "这个类型不预览，直接下载"}, status_code=400)
        size = os.path.getsize(full)
        if size > MAX_TEXT:
            return JSONResponse({"ok": False, "error": f"文件太大（{size} 字节），请下载"}, status_code=400)
        try:
            with open(full, "rb") as f:
                raw = f.read()
            text = raw.decode("utf-8", "replace")
        except Exception as e:
            return JSONResponse({"ok": False, "error": f"读取失败：{e}"}, status_code=400)
        all_lines = text.splitlines()
        cut = max(1, min(int(lines or 2000), 20000))
        shown = "\n".join(all_lines[:cut])
        return JSONResponse({"ok": True, "path": path, "size": size,
                             "total_lines": len(all_lines), "shown_lines": min(cut, len(all_lines)),
                             "truncated": len(all_lines) > cut, "text": shown})

    @app.get("/api/assets/raw")
    async def api_raw(root: str = "feed_box", path: str = ""):
        full, err = _resolve(root, path)
        if err:
            return JSONResponse({"ok": False, "error": err}, status_code=400)
        if not os.path.isfile(full):
            return JSONResponse({"ok": False, "error": "不是文件"}, status_code=400)
        return FileResponse(full, filename=os.path.basename(full))

    @app.get("/api/assets/zip")
    async def api_zip(root: str = "feed_box", path: str = ""):
        """[v8-20261231] 加 path：可以只打一个子目录（比如某个临时插件文件夹）整包下载，
        不用把整个根目录（投喂箱 200+ 文件）一起打包。path 为空＝原来的整根打包。"""
        base, err = _resolve(root, path)
        if err:
            return JSONResponse({"ok": False, "error": err}, status_code=400)
        if not os.path.isdir(base):
            return JSONResponse({"ok": False, "error": "不是目录，文件请点「下载」"}, status_code=400)
        files, total, _ = _walk(base)
        if not files:
            return JSONResponse({"ok": False, "error": "这个目录是空的，没有可打包的文件"}, status_code=400)
        if total > MAX_ZIP_TOTAL:
            return JSONResponse({"ok": False, "error": f"目录太大（{total} 字节），超过 {MAX_ZIP_TOTAL // (1024*1024)}MB 打包上限"}, status_code=400)
        os.makedirs(ZIP_DIR, exist_ok=True)
        tag = (str(path).strip("/").replace("/", "_").replace("\\", "_") or root)
        name = "%s-%s.zip" % (tag, time.strftime("%Y%m%d-%H%M%S"))
        out = os.path.join(ZIP_DIR, name)
        try:
            with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED, compresslevel=6) as z:
                for f in files:
                    full = os.path.join(base, f["path"])
                    z.write(full, arcname=f["path"])
        except Exception as e:
            return JSONResponse({"ok": False, "error": f"打包失败：{e}"}, status_code=500)
        return FileResponse(out, filename=name,
                            background=BackgroundTask(lambda p=out: os.path.isfile(p) and os.remove(p)))

    @app.post("/api/assets/upload")
    async def api_upload(body: dict):
        body = body or {}
        root = str(body.get("root") or "")
        if root not in ROOTS:
            return JSONResponse({"ok": False, "error": "未知目录"}, status_code=400)
        rel = body.get("path") or body.get("name") or ""
        rel = os.path.basename(str(rel)) if "/" not in str(rel) else str(rel)
        full, err = _resolve(root, rel)
        if err:
            return JSONResponse({"ok": False, "error": err}, status_code=400)
        if not rel:
            return JSONResponse({"ok": False, "error": "缺少文件名"}, status_code=400)

        b64 = str(body.get("content_b64") or "")
        if b64.startswith("data:") and "base64," in b64:
            b64 = b64.split("base64,", 1)[1]
        b64 = b64.strip()
        if not b64:
            return JSONResponse({"ok": False, "error": "文件内容为空"}, status_code=400)
        if len(b64) > MAX_UPLOAD * 2:
            return JSONResponse({"ok": False, "error": "文件太大（上限 32MB）"}, status_code=400)
        try:
            raw = base64.b64decode(b64)
        except Exception:
            return JSONResponse({"ok": False, "error": "base64 解码失败"}, status_code=400)
        if len(raw) > MAX_UPLOAD:
            return JSONResponse({"ok": False, "error": f"文件太大（{len(raw)} 字节，上限 32MB）"}, status_code=400)

        overwrite = body.get("overwrite")
        overwrite = True if overwrite in (True, "true", "1", 1) else False
        exists = os.path.exists(full)
        if exists and os.path.isdir(full):
            return JSONResponse({"ok": False, "error": "目标是个目录，不能覆盖"}, status_code=400)
        if exists and not overwrite:
            return JSONResponse({"ok": False, "exists": True,
                                 "error": "同名文件已存在（勾选“覆盖同名”才会替换）"}, status_code=409)

        backup = ""
        if exists:
            try:
                os.makedirs(BAK_DIR, exist_ok=True)
                bdir = os.path.join(BAK_DIR, root)
                os.makedirs(bdir, exist_ok=True)
                backup = os.path.join(bdir, rel.replace("/", "_") + ".bak-" + time.strftime("%Y%m%d-%H%M%S"))
                import shutil
                shutil.copy2(full, backup)
                _prune_backups(backup)
            except Exception as e:
                logger.warning(f"⚠️ 上传前备份失败（继续写入）: {e}")
                backup = ""

        try:
            os.makedirs(os.path.dirname(full), exist_ok=True)
            tmp = full + ".part-%d" % os.getpid()
            with open(tmp, "wb") as f:
                f.write(raw)
            os.replace(tmp, full)
        except Exception as e:
            return JSONResponse({"ok": False, "error": f"写入失败：{e}"}, status_code=500)

        return JSONResponse({"ok": True, "root": root, "path": rel, "size": len(raw),
                             "replaced": bool(exists), "backup": backup})

    @app.post("/api/assets/upload_pkg")
    async def api_upload_pkg(body: dict):
        """上传一个插件包（zip），整包替换 <root>/<包名>/ 这个目录。
        上传=替换：旧包整目录先备份到 data/asset_bak，再抹掉重铺新包，不会残留旧文件。
        zip 里若所有条目都在 <包名>/ 下，会自动剥掉这一层。"""
        body = body or {}
        root = str(body.get("root") or "tmp_plugins")
        if root not in ROOTS:
            return JSONResponse({"ok": False, "error": "未知目录"}, status_code=400)

        b64 = str(body.get("content_b64") or "")
        if b64.startswith("data:") and "base64," in b64:
            b64 = b64.split("base64,", 1)[1]
        b64 = b64.strip()
        if not b64:
            return JSONResponse({"ok": False, "error": "包内容为空"}, status_code=400)
        if len(b64) > MAX_PKG_ZIP * 2:
            return JSONResponse({"ok": False, "error": "插件包太大（zip 上限 32MB）"}, status_code=400)
        try:
            raw = base64.b64decode(b64)
        except Exception:
            return JSONResponse({"ok": False, "error": "base64 解码失败"}, status_code=400)
        if len(raw) > MAX_PKG_ZIP:
            return JSONResponse({"ok": False, "error": "插件包太大（zip 上限 32MB）"}, status_code=400)
        try:
            zf = zipfile.ZipFile(io.BytesIO(raw))
        except Exception as e:
            return JSONResponse({"ok": False, "error": f"不是有效的 zip 包：{e}"}, status_code=400)

        try:
            names = [n for n in zf.namelist() if not n.endswith("/")]
            if not names:
                return JSONResponse({"ok": False, "error": "包是空的"}, status_code=400)
            if len(names) > MAX_PKG_FILES:
                return JSONResponse({"ok": False, "error": f"包内文件太多（{len(names)}，上限 {MAX_PKG_FILES}）"}, status_code=400)

            # zip 内若有统一顶层目录（最常见的 <插件名>/xxx），就剥掉这一层；
            # 包名留空时，直接用这个顶层目录名当插件包名
            firsts = set(n.split("/")[0] for n in names)
            common = None
            if len(firsts) == 1:
                f0 = list(firsts)[0]
                if all(n.startswith(f0 + "/") for n in names):
                    common = f0
            prefix = (common + "/") if common else ""
            name = _safe_pkg_name(body.get("name") or common or "")
            if not name:
                return JSONResponse({"ok": False,
                                     "error": "请填包名（单段目录名：字母数字下划线短横线中文）"},
                                    status_code=400)
            if name == "zztest":
                return JSONResponse({"ok": False,
                                     "error": "zztest 是常驻模板插件，不允许从这里覆盖；要改它请找管理员"},
                                    status_code=400)

            plan = []
            total = 0
            for n in names:
                rel = n[len(prefix):] if prefix else n
                safe = _safe_rel(rel)
                if not safe:
                    return JSONResponse({"ok": False, "error": "包内有非法路径：" + n}, status_code=400)
                total += zf.getinfo(n).file_size
                plan.append((n, safe))
            if total > MAX_PKG_UNZIP:
                return JSONResponse({"ok": False,
                                     "error": f"解压后太大（{total} 字节，上限 128MB）"}, status_code=400)

            dest, err = _resolve(root, name)
            if err:
                return JSONResponse({"ok": False, "error": err}, status_code=400)

            replaced = os.path.isdir(dest)
            backup = ""
            if replaced:
                try:
                    bdir = os.path.join(BAK_DIR, root)
                    os.makedirs(bdir, exist_ok=True)
                    backup = os.path.join(bdir, name + ".bak-" + time.strftime("%Y%m%d-%H%M%S"))
                    shutil.copytree(dest, backup)
                    _prune_dirs(bdir, name)
                    shutil.rmtree(dest)
                except Exception as e:
                    return JSONResponse({"ok": False, "error": f"旧包备份失败，未替换：{e}"}, status_code=500)
            try:
                os.makedirs(dest, exist_ok=True)
                for zn, rel in plan:
                    full = os.path.join(dest, rel)
                    os.makedirs(os.path.dirname(full), exist_ok=True)
                    with zf.open(zn) as src, open(full, "wb") as out:
                        shutil.copyfileobj(src, out)
            except Exception as e:
                return JSONResponse({"ok": False, "error": f"解压失败：{e}"}, status_code=500)
        finally:
            try:
                zf.close()
            except Exception:
                pass

        return JSONResponse({"ok": True, "root": root, "name": name, "files": len(plan),
                             "size": total, "replaced": bool(replaced), "backup": backup})


# ---- 配置热更新（保存后由 core.config_runtime 调用）----
def _refresh_from_env():
    """重算本模块的模块级常量（保存配置后由 core.config_runtime 调用）"""
    global MAX_UPLOAD, MAX_ZIP_TOTAL, MAX_PKG_ZIP, MAX_PKG_UNZIP, MAX_PKG_FILES
    MAX_UPLOAD = int(float(os.getenv("ASSETS_MAX_UPLOAD_MB", "32")) * 1024 * 1024)
    MAX_ZIP_TOTAL = int(float(os.getenv("ASSETS_MAX_ZIP_MB", "300")) * 1024 * 1024)
    MAX_PKG_ZIP = int(float(os.getenv("ASSETS_MAX_PKG_ZIP_MB", "32")) * 1024 * 1024)
    MAX_PKG_UNZIP = int(float(os.getenv("ASSETS_MAX_PKG_UNZIP_MB", "128")) * 1024 * 1024)
    MAX_PKG_FILES = int(os.getenv("ASSETS_MAX_PKG_FILES", "2000"))

try:
    from core.config_runtime import register_refresher as _reg_cfg_rt
    _reg_cfg_rt(_refresh_from_env)
except Exception:  # pragma: no cover
    pass
