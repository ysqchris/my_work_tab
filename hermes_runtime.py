"""工作台助手的 Hermes 执行层。

把 Hermes Agent（hermes-agent）嵌入现有 Flask 服务：不额外起进程，模型仍用工作台
现有的 OpenAI 兼容端点（AI_BASE_URL / AI_API_KEY / AI_MODEL）。

- 工作台工具：把 app.py 里已有的工具定义注册成 Hermes 的一个独立工具集 `worktable`，
  只开放这些工具和 Hermes 自带的 `memory`，终端、文件、浏览器等内置能力一律不开放。
- 写操作：沿用“模型只能提议、用户确认后才执行”的规则，这里只登记待确认操作。
- 记忆：落在 HERMES_HOME（默认 <数据目录>/hermes）下的 memories/USER.md、MEMORY.md。
"""
import concurrent.futures
import contextvars
import json
import os
import re
import threading

TOOLSET = "worktable"
PREFIX = "wt_"
ENABLED_TOOLSETS = ["worktable", "memory"]
DEFAULT_TIMEOUT = 50
DEFAULT_MAX_STEPS = 12
MAX_CONCURRENT = 3

_tools_lock = threading.Lock()
_tools_version = None
_active_lock = threading.Lock()
_active = 0
_pool = concurrent.futures.ThreadPoolExecutor(max_workers=MAX_CONCURRENT, thread_name_prefix="hermes-agent")
# 工具处理器只注册一次，而回调属于每一轮请求：用上下文变量把本轮的回调带进工具执行处。
_current_hooks = contextvars.ContextVar("hermes_hooks", default=None)


class HermesTimeout(Exception):
    """Hermes 没能在时间预算内完成。"""


class HermesBusy(Exception):
    """同时运行的助手任务已达上限。"""


class Hooks:
    """Hermes 执行过程中回调宿主的三个入口。"""

    def __init__(self, on_write=None, after_tool=None, on_progress=None):
        self.on_write = on_write      # (tool, args) -> 待确认令牌或 None；仅写操作
        self.after_tool = after_tool  # (tool, result_json) -> None；仅只读工具
        self.on_progress = on_progress  # (hermes_tool_name, args) -> None


def hermes_home():
    """Hermes 的数据目录（记忆、会话索引都放这里）。"""
    if os.environ.get("HERMES_HOME"):
        return os.environ["HERMES_HOME"]
    base = os.environ.get("WORKTAB_DATA_DIR") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")
    return os.path.join(base, "hermes")


def enabled():
    """是否启用 Hermes：开关打开、模型已配置，且 hermes-agent 可以导入。"""
    if os.environ.get("AI_AGENT_ENGINE", "").strip().lower() != "hermes":
        return False
    if not all(os.environ.get(k) for k in ("AI_API_KEY", "AI_BASE_URL", "AI_MODEL")):
        return False
    try:
        import run_agent  # noqa: F401
        import tools.registry  # noqa: F401
    except Exception:
        return False
    return True


def _dispatch(name, args, tool_fns, write_tools):
    """Hermes 调用工作台工具时的统一入口，返回 JSON 字符串。"""
    hooks = _current_hooks.get()
    fn = tool_fns.get(name)
    if not fn:
        return json.dumps({"error": "未知工具 " + name}, ensure_ascii=False)
    try:
        if name in write_tools:
            # 写操作不执行：只登记为待确认操作，用户在界面上确认后另走 /api/ai/confirm。
            pending = hooks.on_write(name, args) if hooks and hooks.on_write else None
            return json.dumps({
                "status": "awaiting_confirmation" if pending else "not_proposed",
                "message": ("该操作需要用户确认后才会执行。请用一句话告诉用户你准备做什么，然后结束本轮回复等待确认，"
                            "不要重复调用。" if pending else "本轮待确认操作已达上限，本次没有登记，请让用户稍后再试。"),
            }, ensure_ascii=False)
        result = fn(args)
        if hooks and hooks.after_tool:
            hooks.after_tool(name, result)
        return result
    except Exception as exc:
        return json.dumps({"error": str(exc) or "工具执行失败"}, ensure_ascii=False)


def _register(tools, tool_fns, write_tools):
    """把工作台工具注册进 Hermes；工具列表没有变化时直接返回。"""
    global _tools_version
    with _tools_lock:
        version = tuple(t["function"]["name"] for t in tools)
        if _tools_version == version:
            return
        os.environ["HERMES_HOME"] = hermes_home()
        os.makedirs(os.environ["HERMES_HOME"], exist_ok=True)
        from tools.registry import registry
        from toolsets import TOOLSETS

        names = []
        for spec in tools:
            fn = spec["function"]
            name = fn["name"]
            # 加统一前缀，避免和 Hermes 内置的 web_search 等同名工具冲突。
            hname = PREFIX + name
            names.append(hname)
            registry.register(
                name=hname,
                toolset=TOOLSET,
                schema={"name": hname, "description": fn.get("description", ""),
                        "parameters": fn.get("parameters") or {"type": "object", "properties": {}}},
                handler=(lambda n: lambda args, **kw: _dispatch(n, args, tool_fns, write_tools))(name),
                emoji="⚡",
            )
        TOOLSETS[TOOLSET] = {"description": "查询工作台数据、联网检索、提议工作台操作",
                             "tools": names, "includes": []}
        _tools_version = version


def build_prompt(system_prompt, tool_names):
    """把系统提示里的工具名换成 Hermes 下的实际名字，并补充记忆工具的使用规则。"""
    text = system_prompt
    for name in sorted(tool_names, key=len, reverse=True):
        text = re.sub(r"(?<![A-Za-z0-9_])" + re.escape(name) + r"(?![A-Za-z0-9_])", PREFIX + name, text)
    return text + (
        "\n4）长期记忆：当用户明确要求你记住某个偏好或规则，或对话中出现了长期有效的个人偏好时，"
        "用 memory 工具（action=add，target=user）记下来；工作台里的临时内容（待办、笔记、搜索结果）不要写进记忆。"
        "已经记过的不要重复记录。\n"
        "- 需要新建待办、完成待办、新建笔记、收藏书签、加入鹰眼时，必须直接调用对应的 wt_ 工具来发起，"
        "不要只在文字里描述打算做什么，也不要先询问用户是否确认：调用后界面会自动出现确认卡片，"
        "用户点击确认后才会真正执行。信息不全时才先提问。\n"
        "- 本轮有总时长限制：先完成最关键的一步，不要为了追求全面而反复搜索。"
    )


def run(history, system_prompt, tools, tool_fns, write_tools, hooks, timeout=None):
    """用 Hermes 跑一轮对话并返回最终答复。history 为 user/assistant 交替的消息列表。"""
    if timeout is None:
        timeout = float(os.environ.get("AI_AGENT_TIMEOUT") or DEFAULT_TIMEOUT)
    _register(tools, tool_fns, write_tools)
    from run_agent import AIAgent

    global _active
    with _active_lock:
        if _active >= MAX_CONCURRENT:
            raise HermesBusy()
        _active += 1
    try:
        agent = AIAgent(
            provider="custom",
            base_url=os.environ["AI_BASE_URL"],
            api_key=os.environ["AI_API_KEY"],
            model=os.environ["AI_MODEL"],
            quiet_mode=True,
            enabled_toolsets=ENABLED_TOOLSETS,
            max_iterations=int(os.environ.get("AI_AGENT_MAX_STEPS") or DEFAULT_MAX_STEPS),
            skip_context_files=True,
            ephemeral_system_prompt=build_prompt(system_prompt, tool_fns.keys()),
            tool_start_callback=(hooks.on_progress and (lambda call_id, tool_name, args: hooks.on_progress(tool_name, args))),
        )
    except Exception:
        with _active_lock:
            _active -= 1
        raise

    def _work():
        context_token = _current_hooks.set(hooks)
        try:
            return agent.run_conversation(
                user_message=history[-1]["content"],
                conversation_history=[{"role": m["role"], "content": m["content"]} for m in history[:-1]] or None,
            )
        finally:
            _current_hooks.reset(context_token)
            try:
                agent.close()
            except Exception:
                pass

    future = _pool.submit(_work)
    try:
        result = future.result(timeout=timeout)
    except concurrent.futures.TimeoutError:
        agent.interrupt("（系统提示：本轮时间已到，请立即根据已有资料作答。）")
        raise HermesTimeout()
    finally:
        with _active_lock:
            _active -= 1
    return str((result or {}).get("final_response") or "").strip()


def memory_files():
    """返回当前记忆目录下的文件名，供状态展示使用。"""
    try:
        return sorted(os.listdir(os.path.join(hermes_home(), "memories")))
    except OSError:
        return []
