#openbot/features/devverify/ai_client.py
"""
AI客户端（OpenAI兼容接口）
支持豆包/OpenAI/Kimi/通义千问等
"""
import os
import json
import asyncio  # [FIX-20261024-C-03] 补 import asyncio（_spawn_notify 使用）
import logging
import httpx
from typing import List, Dict, Any

logger = logging.getLogger(__name__)

# 从环境变量读取配置（兜底默认值，与 config.default.json 保持一致）
AI_BASE_URL = os.getenv("AI_BASE_URL", "https://open.bigmodel.cn/api/paas/v4")
AI_API_KEY = os.getenv("AI_API_KEY", "")
AI_MODEL = os.getenv("AI_MODEL", "glm-4-flash")


# token/额度/认证类错误提示词（命中就判定为 token 问题，需主动通知管理员）
_TOKEN_HINTS = (
    "401", "402", "403", "429",
    "quota", "insufficient", "balance", "billing", "payment required",
    "unauthorized", "invalid api key", "rate limit", "exceeded",
    "欠费", "额度", "余额", "充值", "认证失败",
)

# 后台 token 报警任务集合（防 GC，运行中 task 持有引用）
_notify_tasks = set()

# 最近一次对话的 token 用量（供 /status 或 AI 自查；累计本次请求所有轮次）
LAST_USAGE = {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0, "rounds": 0}

# 单个工具结果回填给模型的最大字符数（防止一次读大文件把上下文撑爆）
MAX_TOOL_RESULT_CHARS = int(os.getenv("AI_MAX_TOOL_CHARS", "6000"))


def _reset_usage():
    LAST_USAGE.update({"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0, "rounds": 0})


def _accumulate_usage(data):
    """累计 usage；接口不返回 usage 时静默跳过"""
    try:
        u = (data or {}).get("usage") or {}
        LAST_USAGE["prompt_tokens"] += int(u.get("prompt_tokens") or 0)
        LAST_USAGE["completion_tokens"] += int(u.get("completion_tokens") or 0)
        LAST_USAGE["total_tokens"] += int(u.get("total_tokens") or 0)
        LAST_USAGE["rounds"] += 1
    except Exception:
        pass


def _truncate_result(text: str, limit: int = MAX_TOOL_RESULT_CHARS) -> str:
    """工具结果超长时截断并明确标注，让模型知道还有剩余内容"""
    if text is None:
        return ""
    if len(text) <= limit:
        return text
    return (text[:limit]
            + f"\n...[结果已截断：共 {len(text)} 字符，只回填前 {limit} 字符；"
              "需要更多请用分页/偏移参数再读]")


def _pick_message(data):
    """choices 结构兜底：避免接口返回空 choices 时 KeyError"""
    try:
        choices = (data or {}).get("choices") or []
        if not choices:
            return {}, "empty_choices"
        return (choices[0] or {}).get("message") or {}, (choices[0] or {}).get("finish_reason")
    except Exception:
        return {}, "bad_choices"


def _is_token_error(text):
    """判断 AI 调用失败是否属于 token/额度/认证问题（这类需要主动提醒管理员）。"""
    if not text:
        return False
    low = str(text).lower()
    return any(h in low for h in _TOKEN_HINTS)


async def _notify_token_issue(err_text):
    """AI token 出问题时，通过 bot 私聊管理员提醒（不阻塞调用方，失败静默）。"""
    try:
        from core.context import get_manager
        mgr = get_manager()
        if not mgr or not getattr(mgr, "bot_app", None) or not mgr.bot_app.bot:
            return
        ids = set()
        for k in ("ADMIN_ID", "OWNER_ID"):
            v = os.environ.get(k) or ""
            for x in v.replace(" ", "").split(","):
                x = x.strip()
                if x.lstrip("-").isdigit():
                    ids.add(int(x))
        if not ids:
            return
        text = "⚠️ AI 模型 token/额度出问题，请检查！\n" + str(err_text)[:300]
        for uid in ids:
            try:
                await mgr.bot_app.bot.send_message(uid, text)
            except Exception:
                pass
    except Exception:
        pass


def _spawn_notify(err_text):
    """异步触发 token 报警（后台发，不阻塞 AI 调用返回）。"""
    t = asyncio.create_task(_notify_token_issue(err_text))
    _notify_tasks.add(t)
    t.add_done_callback(_notify_tasks.discard)


def _load_env_ai():
    """每次调用动态读 AI 配置（支持 /aimodel 热切换，无需重启）。

    配置来源已从 .env 迁到 Web 配置体系（ConfigStore：config.default.json 默认值 +
    data/config/openbot.json 差异值，合并后的值同时回写 os.environ）。
    不再读 /app/.env；读失败时回退到模块级默认值。"""
    cfg = {
        "model": AI_MODEL, "base_url": AI_BASE_URL, "api_key": AI_API_KEY,
        "model_list": [], "base_url_list": [], "key_list": [],
    }
    try:
        from core.config_store import ConfigStore
        m = ConfigStore().read_merged()

        def _g(k):
            return (m.get(k) or os.environ.get(k) or "").strip()

        cfg["model"] = _g("AI_MODEL") or cfg["model"]
        cfg["base_url"] = _g("AI_BASE_URL") or cfg["base_url"]
        cfg["api_key"] = _g("AI_API_KEY") or cfg["api_key"]
        cfg["model_list"] = [x.strip() for x in _g("AI_MODEL_LIST").split(",") if x.strip()]
        cfg["base_url_list"] = [x.strip() for x in _g("AI_BASE_URL_LIST").split(",") if x.strip()]
        cfg["key_list"] = [x.strip() for x in _g("AI_API_KEY_LIST").split(",") if x.strip()]
    except Exception as e:
        logger.warning(f"读取 AI 配置失败（用默认值）: {e}")
    return cfg


async def chat_with_tools(
    messages: List[Dict[str, str]],
    tools: List[Dict[str, Any]],
    tool_functions: Dict[str, callable]
) -> str:
    """
    带function calling的对话
    1. 发消息给AI
    2. AI返回要调用的工具
    3. 执行工具
    4. 把结果发回给AI
    5. AI返回最终回复
    """
    # 每次调用动态读取配置（支持 /aimodel 热切换）
    cfg = _load_env_ai()
    _reset_usage()
    if not cfg["api_key"]:
        _spawn_notify("未配置 AI_API_KEY（Web 配置里缺少或为空）")
        return "❌ 未配置 AI_API_KEY，请在 /settings 页面「AI 插件」里填写"

    # 多平台多模型：主模型用 cfg 的 base_url/key/model；
    # 备用模型从 model_list 取，每个可用 base_url_list/key_list 指定独立端点
    # （支持跨平台故障转移，如：主=国家超算免费，备=火山方舟）
    models = [(cfg["model"], cfg["base_url"], cfg["api_key"])]
    bl = cfg["base_url_list"]
    kl = cfg["key_list"]
    for i, m in enumerate(cfg["model_list"]):
        if not m:
            continue
        if any(m == x[0] for x in models):
            continue
        b = bl[i] if i < len(bl) else cfg["base_url"]
        k = kl[i] if i < len(kl) else cfg["api_key"]
        models.append((m, b, k))

    # [FIX-20261024-C-16] 单模型 read 超时从 300s 降到 120s，多模型串行时总耗时可控
    timeout = httpx.Timeout(connect=10, read=120, write=60, pool=10)
    async with httpx.AsyncClient(timeout=timeout, trust_env=False) as client:
        data = None
        used_model = None
        last_err = "未知错误"
        # [FIX-20261024-C-16] 总耗时上限 180s（多模型串行兜底）
        overall_deadline = asyncio.get_event_loop().time() + 180
        for model, base_url, api_key in models:
            if asyncio.get_event_loop().time() > overall_deadline:
                last_err = "总耗时超限（180s），跳过剩余模型"
                break
            headers = {
                "Authorization": f"Bearer {api_key}",
                "Content-Type": "application/json"
            }
            url = f"{base_url}/chat/completions"
            payload = {
                "model": model,
                "messages": messages,
                "tools": tools,
                "tool_choice": "auto",
                "max_tokens": 4096
            }
            try:
                resp = await client.post(url, headers=headers, json=payload)
                d = resp.json()
                if "error" in d:
                    last_err = d["error"].get("message", "未知错误")
                    continue
                data = d
                used_model = model
                _accumulate_usage(d)
                break
            except Exception as e:
                last_err = str(e)
                continue
        if data is None:
            if _is_token_error(last_err):
                _spawn_notify(last_err)
            return f"❌ AI调用失败（已尝试 {len(models)} 个模型，均失败）: {last_err}"
        if used_model != cfg["model"]:
            logger.warning(f"主模型 {cfg['model']} 不可用，已自动切换备用模型 {used_model}")

        choice, finish_reason = _pick_message(data)
        if not choice:
            return "❌ AI 返回结构异常（choices 为空），请稍后重试或 /aimodel 切换模型"

        # 多轮工具循环：AI 可连续调用工具（如连续读多个文件），直到 AI 决定总结（不再要工具）
        MAX_TOOL_ROUNDS = int(os.getenv("AI_MAX_TOOL_ROUNDS", "20"))
        rounds = 0
        while choice.get("tool_calls"):
            rounds += 1
            if rounds > MAX_TOOL_ROUNDS:
                return f"❌ AI 工具调用轮数超限（>{MAX_TOOL_ROUNDS}轮），已停止，请缩小任务范围再试"
            # 把AI的回复加到消息里
            messages.append(choice)

            for tool_call in choice["tool_calls"]:
                func_name = tool_call["function"]["name"]
                try:
                    func_args = json.loads(tool_call["function"]["arguments"])
                except Exception:
                    func_args = {}

                # [FIX-20261024-C-21] 工具参数可能含敏感内容，日志降 DEBUG
                logger.debug(f"🤖 AI调用工具: {func_name}, 参数: {func_args}")

                # 执行工具
                if func_name in tool_functions:
                    try:
                        result = await tool_functions[func_name](**func_args)
                        result_str = json.dumps(result, ensure_ascii=False, default=str)
                    except Exception as e:
                        result_str = json.dumps({"error": str(e)}, ensure_ascii=False)
                else:
                    result_str = json.dumps({"error": f"未知工具: {func_name}"}, ensure_ascii=False)

                # 把工具结果发回给AI（超长截断，避免一次撑爆上下文）
                messages.append({
                    "role": "tool",
                    "tool_call_id": tool_call["id"],
                    "name": func_name,
                    "content": _truncate_result(result_str)
                })

            # 下一轮：继续让AI决定（带 tools，多模型容错）
            data = None
            last_err = "未知错误"
            for model, base_url, api_key in models:
                headers = {
                    "Authorization": f"Bearer {api_key}",
                    "Content-Type": "application/json"
                }
                url = f"{base_url}/chat/completions"
                payload = {
                    "model": model,
                    "messages": messages,
                    "tools": tools,
                    "tool_choice": "auto",
                    "max_tokens": 4096
                }
                try:
                    resp = await client.post(url, headers=headers, json=payload)
                    d = resp.json()
                    if "error" in d:
                        last_err = d["error"].get("message", "未知错误")
                        continue
                    data = d
                    _accumulate_usage(d)
                    break
                except Exception as e:
                    last_err = str(e)
                    continue
            if data is None:
                if _is_token_error(last_err):
                    _spawn_notify(last_err)
                return f"❌ AI 工具循环失败（已尝试 {len(models)} 个模型，均失败）: {last_err}"
            choice, finish_reason = _pick_message(data)
            if not choice:
                return "❌ AI 返回结构异常（choices 为空），工具循环中止"

        # AI 最终回复（无工具调用）
        text = choice.get("content") or "（AI 未返回内容）"
        if finish_reason == "length":
            text += "\n\n⚠️ 输出被 max_tokens 截断（finish_reason=length），内容可能不完整；" \
                    "可让我分步输出或缩小范围。"
        logger.info(f"🧮 AI 用量：轮次 {LAST_USAGE['rounds']}，"
                    f"prompt {LAST_USAGE['prompt_tokens']} / completion {LAST_USAGE['completion_tokens']} "
                    f"/ total {LAST_USAGE['total_tokens']}")
        return text


# ---- 配置热更新（保存后由 core.config_runtime 调用）----
def _refresh_from_env():
    """重算本模块的模块级常量（保存配置后由 core.config_runtime 调用）"""
    global AI_BASE_URL, AI_API_KEY, AI_MODEL, MAX_TOOL_RESULT_CHARS
    AI_BASE_URL = os.getenv("AI_BASE_URL", "https://open.bigmodel.cn/api/paas/v4")
    AI_API_KEY = os.getenv("AI_API_KEY", "")
    AI_MODEL = os.getenv("AI_MODEL", "glm-4-flash")
    MAX_TOOL_RESULT_CHARS = int(os.getenv("AI_MAX_TOOL_CHARS", "6000"))

try:
    from core.config_runtime import register_refresher as _reg_cfg_rt
    _reg_cfg_rt(_refresh_from_env)
except Exception:  # pragma: no cover
    pass
