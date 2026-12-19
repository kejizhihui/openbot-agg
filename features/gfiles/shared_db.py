# -*- coding: utf-8 -*-
"""
【插件】/look Web 服务 - OpenBot 群文件查看器（端口 7777）
- 启动: 由 main.py 单进程拉起（不再走 child_services 独立子进程）
- 访问: http://127.0.0.1:7777
- Docker 挂载: -p 7777:7777
功能:
  1. 文件清单表格（搜索/状态/重复/来源筛选 + 表头排序）
  2. 来源下拉列出你拥有的全部群（可输入搜索选定群）
  3. 点击"来源"单元格或选定群 → 显示群详细信息
数据来源: data/download_tasks.db（只读，不修改任何数据）
"""
import sys
import sqlite3

# Windows 下 stdout 默认 GBK，print 中文/emoji 会 UnicodeEncodeError 崩溃；
# 强制 UTF-8 + 容错替换，保证独立进程/子进程拉起时都能正常输出
if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass
if hasattr(sys.stderr, "reconfigure"):
    try:
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass


# look 插件独立数据库（群文件查询/对话列表/web请求）
from features.gfiles.db import _db_conn
# 下载任务数据库（只读，用于视图1显示下载任务列表）
from core.database import _db_conn as _download_db_conn

# 任务状态
TASK_PENDING = 0
TASK_DOWNLOADING = 1
TASK_DONE = 2
TASK_FAILED = 3
TASK_SKIPPED = 4    # 已删除/无媒体（源文件已失效）




# ==== 基础数据库查询（3 个逻辑共用）====
def query_db(sql, params=()):
    """查 look 数据库（dialogs/web_requests/group_stats）"""
    conn = _db_conn()
    conn.row_factory = sqlite3.Row
    rows = conn.execute(sql, params).fetchall()
    conn.close()
    return rows


def query_cache_db(sql, params=()):
    """查 core 共享扫描缓存（media_cache.db 的 group_files）"""
    from core.media_cache import DB_PATH
    from core.media_cache import _conn
    conn = _conn()
    conn.row_factory = sqlite3.Row
    rows = conn.execute(sql, params).fetchall()
    conn.close()
    return rows


def _has_media_type_col():
    """检测 group_files 是否已有 media_type 列（v1.2 迁移后为 True）。
    True → 分类统一用扫描器写入的 media_type（与扫描日志同口径）；
    False → 降级用扩展名现算（兼容未迁移的旧库）。"""
    try:
        from core.media_cache import _conn
        conn = _conn()
        cols = [r[1] for r in conn.execute("PRAGMA table_info(group_files)").fetchall()]
        conn.close()
        return "media_type" in cols
    except Exception:
        return False


def _has_grouped_id_col():
    """检测 group_files 是否已有 grouped_id 列（媒体组/相册 ID，聚合下载/聚合转发用）。"""
    try:
        from core.media_cache import _conn
        conn = _conn()
        cols = [r[1] for r in conn.execute("PRAGMA table_info(group_files)").fetchall()]
        conn.close()
        return "grouped_id" in cols
    except Exception:
        return False


def query_download_db(sql, params=()):
    """查下载数据库（jobs/tasks，只读，用于视图1显示下载任务）"""
    conn = _download_db_conn()
    conn.row_factory = sqlite3.Row
    rows = conn.execute(sql, params).fetchall()
    conn.close()
    return rows



def _ext_cond(ext_list):
    """扩展名列表 → SQL LIKE 条件片段（与分类统计同一口径）"""
    return " OR ".join("LOWER(file_name) LIKE '%" + e + "'" for e in ext_list.split())


_IMG_EXT = ".jpg .jpeg .png .gif .webp .bmp .svg .heic .ico .tiff"
_VID_EXT = ".mp4 .mkv .avi .mov .wmv .flv .webm .m4v .mpg .mpeg .3gp .ts .rmvb"
_AUD_EXT = ".mp3 .flac .wav .m4a .aac .ogg .opus .wma .ape .mid"


