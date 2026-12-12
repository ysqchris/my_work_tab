"""MCP 入口：把工作台已有的工具开放给外部 Agent（例如 IMate 数字同事）调用。

- 地址：POST /api/mcp（Streamable HTTP，无状态：每次请求独立处理，不维持会话）
- 鉴权：请求头 Authorization: Bearer <API_TOKEN>，与 /api/* 自动化调用共用同一个令牌。
  即使工作台未开启登录密码，MCP 入口也强制校验令牌；未配置 API_TOKEN 时入口关闭。
- 协议：只实现 MCP 的 initialize / ping / tools/list / tools/call 与通知，
  响应格式跟随客户端：Accept 含 application/json 时返回 JSON，否则返回 SSE。
- 开放哪些工具由调用方（app.py）传入，本模块不关心工具的具体实现。
"""
import hmac
import json
import os
import time

from flask import Response, request

_PROTOCOLS = ("2024-11-05", "2025-03-26", "2025-06-18")
_PARSE_ERROR, _INVALID_REQUEST, _METHOD_NOT_FOUND, _INVALID_PARAMS = -32700, -32600, -32601, -32602
_AUTH_REALM = 'Bearer realm="worktable-mcp"'


def _token():
    return (os.environ.get("API_TOKEN") or "").strip()


def _send(payload, status=200, headers=None):
    """按客户端 Accept 决定返回 JSON 还是单条 SSE 事件。"""
    headers = dict(headers or {})
    if "application/json" in request.headers.get("Accept", ""):
        body = json.dumps(payload, ensure_ascii=False) if payload is not None else ""
        return Response(body, status=status, mimetype="application/json", headers=headers)
    if status != 200 or payload is None:
        return Response(status=status, headers=headers)
    rows = payload if isinstance(payload, list) else [payload]
    body = "".join("event: message\ndata: " + json.dumps(row, ensure_ascii=False) + "\n\n" for row in rows)
    headers["Cache-Control"] = "no-cache"
    return Response(body, status=200, mimetype="text/event-stream", headers=headers)


def _error(code, message, msg_id=None):
    return {"jsonrpc": "2.0", "id": msg_id, "error": {"code": code, "message": message}}


def _handle(msg, tools, run_tool):
    """处理单条消息；通知返回 None，调用方直接丢弃。"""
    if not isinstance(msg, dict) or "method" not in msg:
        return _error(_INVALID_REQUEST, "无效的请求")
    method, msg_id = msg["method"], msg.get("id")
    params = msg.get("params") or {}
    if method == "initialize":
        return {"jsonrpc": "2.0", "id": msg_id, "result": {
            "protocolVersion": params.get("protocolVersion") if params.get("protocolVersion") in _PROTOCOLS else _PROTOCOLS[-1],
            "capabilities": {"tools": {}},
            "serverInfo": tools["server"],
            "instructions": tools["instructions"],
        }}
    if method == "ping":
        return {"jsonrpc": "2.0", "id": msg_id, "result": {}}
    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": msg_id, "result": {"tools": tools["list"]()}}
    if method == "tools/call":
        if msg_id is None:
            return _error(_INVALID_REQUEST, "tools/call 不能作为通知发送")
        name = params.get("name")
        if name not in tools["names"]:
            return _error(_INVALID_PARAMS, "未知工具或未开放：" + str(name), msg_id)
        args = params.get("arguments") or {}
        if not isinstance(args, dict):
            return _error(_INVALID_PARAMS, "arguments 必须是对象", msg_id)
        started = time.time()
        raw = run_tool(name, args)
        print(f"[mcp] 工具 {name} {time.time() - started:.1f}s", flush=True)
        try:
            parsed = json.loads(raw)
        except (TypeError, ValueError):
            parsed = None
        failed = isinstance(parsed, dict) and parsed.get("error")
        text = str(failed) if failed else (raw if isinstance(raw, str) else json.dumps(raw, ensure_ascii=False))
        return {"jsonrpc": "2.0", "id": msg_id, "result": {
            "content": [{"type": "text", "text": text}], "isError": bool(failed)}}
    if method.startswith("notifications/"):
        return None
    return _error(_METHOD_NOT_FOUND, "不支持的方法：" + str(method), msg_id)


def register(app, path, server_info, instructions, tool_defs, tool_fns):
    """在 Flask 应用上注册 MCP 入口。

    tool_defs / tool_fns 复用助手已有的工具定义与实现（OpenAI function 格式）。
    """
    names = set(tool_defs)
    catalog = {
        "server": server_info,
        "instructions": instructions,
        "names": names,
        # annotations（readOnlyHint）为可选字段，用于告诉客户端哪些工具只读、哪些会写入数据
        "list": lambda: [{"name": name, "description": tool_defs[name]["description"],
                          "inputSchema": tool_defs[name]["parameters"],
                          "annotations": tool_defs[name].get("annotations") or {}} for name in tool_defs],
    }
    run_tool = lambda name, args: tool_fns[name](args)

    @app.after_request
    def _mcp_auth_header(resp):
        if request.path == path and resp.status_code == 401:
            resp.headers["WWW-Authenticate"] = _AUTH_REALM
        return resp

    @app.route(path, methods=["GET", "POST", "DELETE"])
    def mcp_entry():
        token = _token()
        if not token:
            return _send(_error(-32000, "服务端未配置 API_TOKEN，MCP 入口未开放"), 503)
        given = request.headers.get("Authorization", "")
        supplied = given[7:].strip() if given.lower().startswith("bearer ") else ""
        if not supplied or not hmac.compare_digest(supplied, token):
            return _send(_error(-32000, "未授权：请在请求头带上 Authorization: Bearer <API_TOKEN>"), 401)
        # 无状态模式下不建立长连接：GET（服务端推送流）和 DELETE（结束会话）都不需要
        if request.method != "POST":
            return Response(status=405, headers={"Allow": "POST"})

        body = request.get_json(force=True, silent=True)
        if body is None:
            return _send(_error(_PARSE_ERROR, "请求体不是合法的 JSON"))
        batch = isinstance(body, list)
        replies = [r for r in (_handle(m, catalog, run_tool) for m in (body if batch else [body])) if r]
        if not replies:
            return Response(status=202)
        return _send(replies if batch else replies[0])
