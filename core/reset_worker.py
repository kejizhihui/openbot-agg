# core/reset_worker.py
"""
【重置执行器】/czbot 重置的两段式实现。

为什么不在命令里直接删：
    删除 data/*.db 时进程还开着这些库的连接，下一次访问会新建一个「空文件」，
    于是立刻 no such table: sessions / devverify_requests，bot 半瘫且只能人工重启。
    所以命令只做「备份 .env + 落标记 + 重启进程」，真正的删除放到下次启动、
    任何连接和线程建立之前执行（那时删完，模块会自己按 schema 重建空库）。

流程：
    /czbot 验证码 → write_marker() → os.execv 重启
    进程启动 → apply_pending_reset()（本文件）→ setup_logger() → 正常起 bot
"""
import json
import os
import shutil
import sys
import time

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(BASE_DIR, "data")
MARKER = os.path.join(DATA_DIR, ".reset_pending.json")
RESULT = os.path.join(DATA_DIR, ".reset_result.json")


def write_marker(by_uid=None):
    """落重置标记（下一步重启后由 apply_pending_reset 执行）"""
    os.makedirs(DATA_DIR, exist_ok=True)
    with open(MARKER, "w", encoding="utf-8") as f:
        json.dump({"ts": time.time(), "by": by_uid, "at": time.strftime("%Y-%m-%d %H:%M:%S")}, f)


def has_marker() -> bool:
    return os.path.exists(MARKER)


def _clear_dir(path, label, ok, fail):
    try:
        if not os.path.isdir(path):
            ok.append(f"{label} 不存在（跳过）")
            return
        n = 0
        for name in os.listdir(path):
            fp = os.path.join(path, name)
            try:
                if os.path.isdir(fp) and not os.path.islink(fp):
                    shutil.rmtree(fp, ignore_errors=True)
                else:
                    os.remove(fp)
                n += 1
            except Exception:
                pass
        ok.append(f"{label} 已清空（{n} 项）")
    except Exception as e:
        fail.append(f"{label} 清理失败: {e}")


def apply_pending_reset():
    """启动时调用：若存在重置标记则执行清理。返回结果 dict（无标记返回 None）。"""
    if not os.path.exists(MARKER):
        return None

    ok, fail = [], []
    # 1. .env 只备份、不覆盖（覆盖会把 bot 弄死，且备份原本写在容器层重启即丢）
    env = os.path.join(BASE_DIR, ".env")
    bak = os.path.join(DATA_DIR, "env.bak")
    try:
        if os.path.exists(env) and os.path.getsize(env) > 0:
            shutil.copy2(env, bak)
            ok.append("配置已备份到 data/env.bak（.env 未被覆盖，bot 可继续启动）")
        else:
            ok.append(".env 不存在（跳过备份）")
    except Exception as e:
        fail.append(f".env 备份失败: {e}")

    # 2. data/ 下全部数据库（含 system_status.db：原来清单漏了它）
    n_db = 0
    try:
        for name in os.listdir(DATA_DIR):
            if name.endswith((".db", ".db-wal", ".db-shm", ".db-journal")):
                try:
                    os.remove(os.path.join(DATA_DIR, name))
                    n_db += 1
                except Exception as e:
                    fail.append(f"{name} 删除失败: {e}")
        ok.append(f"数据库已全部删除（{n_db} 个文件，模块启动时按 schema 重建空库）")
    except Exception as e:
        fail.append(f"数据库清理失败: {e}")

    # 3. admin 权限配置
    pp = os.path.join(DATA_DIR, "admin_permissions.json")
    try:
        if os.path.exists(pp):
            os.remove(pp)
            ok.append("admin 权限配置已清空")
        else:
            ok.append("admin 权限配置不存在（跳过）")
    except Exception as e:
        fail.append(f"权限配置删除失败: {e}")

    # 4. 登录态
    sp = os.path.join(BASE_DIR, "sessions", "openbot.session")
    try:
        if os.path.exists(sp):
            os.remove(sp)
            ok.append("登录态 openbot.session 已删除（需重新 /mtlogin）")
        else:
            ok.append("登录态不存在（跳过）")
    except Exception as e:
        fail.append(f"登录态删除失败: {e}")

    # 5. 日志 / 6. 下载内容
    _clear_dir(os.path.join(BASE_DIR, "logs"), "logs", ok, fail)
    _clear_dir(os.path.join(BASE_DIR, "download"), "download", ok, fail)

    # 7. __pycache__
    try:
        n = 0
        for root, dirs, _files in os.walk(BASE_DIR):
            for d in list(dirs):
                if d == "__pycache__":
                    shutil.rmtree(os.path.join(root, d), ignore_errors=True)
                    dirs.remove(d)
                    n += 1
        ok.append(f"__pycache__ 已删除（{n} 个目录）")
    except Exception as e:
        fail.append(f"__pycache__ 清理失败: {e}")

    result = {"ok": ok, "fail": fail, "at": time.strftime("%Y-%m-%d %H:%M:%S")}
    try:
        with open(RESULT, "w", encoding="utf-8") as f:
            json.dump(result, f, ensure_ascii=False, indent=1)
    except Exception:
        pass
    try:
        os.remove(MARKER)
    except Exception:
        pass

    # 此时 logger 还没初始化，直接写 stderr（容器日志能看到）
    print("♻️ 收到重置标记，启动前清理已执行：成功 %d 项 / 失败 %d 项" % (len(ok), len(fail)), file=sys.stderr, flush=True)
    for item in fail:
        print("   失败: " + item, file=sys.stderr, flush=True)
    return result
