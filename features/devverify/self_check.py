# -*- coding: utf-8 -*-
"""
features/devverify/self_check.py —— 自主巡检（AI 调教第2项）
确定性健康检查后台循环：不调用 LLM（省 token），每 15 分钟跑一次，
发现异常（MTProto 断连 / 下载任务异常积压 / 磁盘不足）记录日志并私聊管理员。
"""
import os
import asyncio
import logging

logger = logging.getLogger(__name__)

CHECK_INTERVAL = int(os.getenv("SELF_CHECK_INTERVAL", "900"))

# 自动消化防并发：同一时刻只允许一个 AI 消化任务在跑（避免重复吃/重复 token）
_digest_busy = False
_digest_task = None

async def _notify_admins(manager, text):
    """私聊所有管理员（失败不影响巡检）。
    修复(2026-10-22)：改用 Bot API(bot 身份)发送，避免用 MTProto 账号(用户身份)发给自己
    → 告警落进收藏夹(Saved Messages)的问题。数据源改从 manager.config 读（覆盖 .env 与进程 env），
    ADMIN_ID=账号自己时发给自己=收藏夹，故同时纳入 ADMIN_LIST。"""
    try:
        ids = set()
        for k in ("ADMIN_ID", "ADMIN_LIST"):
            v = manager.config.get(k) or ""
            for x in v.replace(" ", "").split(","):
                x = x.strip()
                if x.lstrip("-").isdigit():
                    ids.add(int(x))
        if not ids:
            logger.warning("巡检通知跳过：未配置 ADMIN_ID/ADMIN_LIST 可接收管理员")
            return
        # 用 Bot API 私聊每位管理员（bot 身份），不走 MTProto 账号（避免发给自己=收藏夹）
        bot = manager.bot_app.bot
        if not bot:
            logger.warning("巡检通知跳过：bot 不可用")
            return
        for uid in ids:
            try:
                await bot.send_message(chat_id=uid, text=text)
            except Exception as e:
                logger.warning(f"巡检通知发送失败 uid={uid}: {e}")
    except Exception as e:
        logger.warning(f"巡检通知通道异常: {e}")


async def _run_check(manager):
    issues = []

    # [2026-12-07] 三项检查改走 core.health_probe（与 /health 共用同一组读数），
    #   阈值统一为 /health 口径：磁盘 < 2GB 或剩余 < 15%。
    # 1) MTProto 连接 / 登录
    try:
        from core.health_probe import probe_mtproto
        r = await probe_mtproto(manager)
        if r.get("ready") is False:
            issues.append(r.get("error") or "MTProto 未就绪或未登录")
    except Exception as e:
        issues.append(f"MTProto 检查异常: {e}")

    # 2) 下载任务健康（异常积压才报，避免误报）
    try:
        from core.health_probe import probe_jobs
        j = probe_jobs()
        if not j.get("ok"):
            raise RuntimeError(j.get("error"))
        n_dl, n_pen, n_li = j["downloading"], j["pending"], j["listening"]
        if n_dl > 10:
            issues.append(f"下载中任务异常多({n_dl})")
        if n_pen > 20:
            issues.append(f"待下载积压({n_pen})")
        logger.info(f"巡检: 下载中={n_dl} 待下载={n_pen} 监听中={n_li}")
    except Exception as e:
        issues.append(f"任务检查异常: {e}")

    # 3) 磁盘空间（与 /health 同口径：< 2GB 或 < 15% 都算不足）
    try:
        from core.health_probe import probe_disk
        d = probe_disk()
        if d.get("ok") and (d["free"] < 2 * 1024 ** 3 or d["free_ratio"] < 0.15):
            issues.append("磁盘空间不足(剩余%dMB, %.0f%%)" % (
                d["free"] // (1024 * 1024), d["free_ratio"] * 100))
    except Exception:
        pass

    if not issues:
        return
    text = "🔍 自主巡检发现异常:\n" + "\n".join(f"- {i}" for i in issues)
    logger.error(text)
    await _notify_admins(manager, text)


async def _auto_digest(manager):
    """后台自动消化投喂箱：投喂箱有新内容时，AI 自动吃透 → 写日记 → 标记已消化。
    复用 /ai 同一套构造（长期记忆注入 + 全部工具），由 AI 自行 digest_feed_list / read_feed_section
    / write_note / record_change_log / mark_feed_digested。不堵塞巡检，不依赖任何人手动发命令。"""
    global _digest_busy
    try:
        from features.devverify.ai_client import chat_with_tools
        from features.devverify.ai_tools import TOOLS, get_tool_functions
        from features.devverify.memory_store import build_memory_context, list_undigested

        _mem = build_memory_context()
        _base = (
            "你是一个聪明的中文AI助手，能调用工具操作Telegram bot、读写项目知识。\n"
            "【本次任务】投喂箱有新内容，请自动消化：先用 digest_feed_list 看未消化清单和摘要，"
            "判断相关性后分批 read_feed_section 读透；把以后任何AI都用得上的可复用要点用 write_note 写入知识库、"
            "重要变更用 record_change_log 记录，最后对真正吃透的文件逐条 mark_feed_digested 标记已消化。"
            "一次别贪多，本次没消化完留待下次巡检继续。内容要简洁（300字内）。\n"
            "【自主学习规则】干完活后判断有没有'以后任何AI都用得上的可复用信息'，有就主动 record_memory_note 写进投喂箱，不要等用户要求。"
        )
        if _mem:
            _base += "\n\n===== 以下是你的长期记忆（用户偏好+项目知识+历史结论），必须遵守并参考 =====" + _mem

        messages = [
            {"role": "system", "content": _base},
            {"role": "user", "content":
                "请消化投喂箱里所有未消化文件（digest 待办）。先看摘要判断相关性，分批读透，"
                "吃透后把可复用要点写入知识库与变更日志，并 mark_feed_digested 标记已消化。"},
        ]
        tools = TOOLS
        tool_functions = get_tool_functions(manager)
        n = len(list_undigested())
        logger.info(f"巡检: 投喂箱未消化 {n} 条，自动触发 AI 消化")
        result = await chat_with_tools(messages, tools, tool_functions)
        logger.info(f"巡检: 自动消化完成 -> {str(result)[:150]}")
    except Exception as e:
        logger.error(f"巡检: 自动消化失败: {e}")
    finally:
        _digest_busy = False


async def _maybe_trigger_digest(manager):
    """发现投喂箱有未消化文件且无进行中的消化 → 后台自动去吃新内容。"""
    global _digest_busy, _digest_task
    if _digest_busy:
        return
    try:
        from features.devverify.memory_store import list_undigested
        if not list_undigested():
            return
    except Exception as e:
        logger.warning(f"巡检: 投喂箱检查失败: {e}")
        return
    _digest_busy = True
    _digest_task = asyncio.create_task(_auto_digest(manager))


async def self_check_loop(manager):
    """后台巡检循环：启动后先等一个间隔再首检，避免与启动恢复抢资源"""
    try:
        await asyncio.sleep(CHECK_INTERVAL)
        while True:
            try:
                await _run_check(manager)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"自主巡检异常: {e}")
            try:
                await _maybe_trigger_digest(manager)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"自动消化触发异常: {e}")
            await asyncio.sleep(CHECK_INTERVAL)
    except asyncio.CancelledError:
        logger.info("自主巡检循环已停止")
    except Exception as e:
        logger.error(f"自主巡检循环崩溃: {e}")


# ---- 配置热更新（保存后由 core.config_runtime 调用）----
def _refresh_from_env():
    """重算本模块的模块级常量（保存配置后由 core.config_runtime 调用）"""
    global CHECK_INTERVAL
    CHECK_INTERVAL = int(os.getenv("SELF_CHECK_INTERVAL", "900"))

try:
    from core.config_runtime import register_refresher as _reg_cfg_rt
    _reg_cfg_rt(_refresh_from_env)
except Exception:  # pragma: no cover
    pass
