import json
import sys
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any


jsonrpc_version = "2.0"
protocol_version = "2025-06-18"

PARSE_ERROR = -32700
INVALID_REQUEST = -32600
METHOD_NOT_FOUND = -32601
INVALID_PARAMS = -32602


@dataclass
class ToolDefn:
    tool_name: str
    metadata: dict[str, Any]  # MCP tool descriptor: name, description, inputSchema
    handler: Callable


def ok(_id: Any, result: dict) -> str:
    return json.dumps({"jsonrpc": jsonrpc_version, "id": _id, "result": result})


def err(_id: Any, code: int, message: str) -> str:
    return json.dumps(
        {"jsonrpc": jsonrpc_version, "id": _id, "error": {"code": code, "message": message}}
    )


class MCPServer:
    def __init__(self):
        self.initialized: bool = False
        self.tools: dict[str, ToolDefn] = {}

    def register_tool(self, tool: ToolDefn) -> None:
        self.tools[tool.tool_name] = tool

    def handle_message(self, raw_line: str) -> str | None:
        try:
            data = json.loads(raw_line)
        except json.JSONDecodeError:
            return err(None, PARSE_ERROR, "Parse error")

        if not isinstance(data, dict):
            return err(None, INVALID_REQUEST, "Invalid Request")

        _id = data.get("id")
        method = data.get("method")
        if data.get("jsonrpc") != jsonrpc_version or not isinstance(method, str):
            return err(_id, INVALID_REQUEST, "Invalid Request")

        print(f"<- {method}", file=sys.stderr)

        # Notifications carry no id and never get a response.
        if "id" not in data:
            return None

        params = data.get("params") or {}
        if not isinstance(params, dict):
            return err(_id, INVALID_PARAMS, "params must be an object")

        match method:
            case "initialize":
                self.initialized = True
                return ok(
                    _id,
                    {
                        "protocolVersion": protocol_version,
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "mcp-postgres", "version": "0.1.0"},
                    },
                )
            case "tools/list":
                if not self.initialized:
                    return err(_id, INVALID_REQUEST, "Server not initialized")
                return ok(_id, {"tools": [t.metadata for t in self.tools.values()]})
            case "tools/call":
                if not self.initialized:
                    return err(_id, INVALID_REQUEST, "Server not initialized")
                name = params.get("name")
                tool = self.tools.get(name) if isinstance(name, str) else None
                if tool is None:
                    return err(_id, INVALID_PARAMS, f"Unknown tool: {name}")
                args = params.get("arguments") or {}
                if not isinstance(args, dict):
                    return err(_id, INVALID_PARAMS, "arguments must be an object")
                missing = [k for k in tool.metadata["inputSchema"].get("required", []) if k not in args]
                if missing:
                    return err(_id, INVALID_PARAMS, f"Missing arguments: {missing}")
                text = tool.handler(**args)
                return ok(_id, {"content": [{"type": "text", "text": text}], "isError": False})
            case _:
                return err(_id, METHOD_NOT_FOUND, f"Method not found: {method}")


def ping(message: str) -> str:
    return f"pong: {message}"


PING_TOOL = ToolDefn(
    tool_name="ping",
    metadata={
        "name": "ping",
        "description": "Echo a message back prefixed with 'pong: '.",
        "inputSchema": {
            "type": "object",
            "properties": {"message": {"type": "string"}},
            "required": ["message"],
        },
    },
    handler=ping,
)


server = MCPServer()
server.register_tool(PING_TOOL)


def serve_stdio() -> None:
    # stdout carries protocol messages only; force bare "\n" (Windows would write "\r\n").
    sys.stdout.reconfigure(encoding="utf-8", newline="\n")  # type: ignore[attr-defined]
    print("mcp-postgres server started (stdio)", file=sys.stderr)
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        response = server.handle_message(line)
        if response is not None:
            sys.stdout.write(response + "\n")
            sys.stdout.flush()


def self_check() -> None:
    s = MCPServer()
    s.register_tool(PING_TOOL)

    def call(msg: Any) -> Any:
        out = s.handle_message(msg if isinstance(msg, str) else json.dumps(msg))
        return None if out is None else json.loads(out)

    def code(resp: dict) -> int:
        return resp["error"]["code"]

    assert code(call("{not json")) == PARSE_ERROR
    assert call("{not json")["id"] is None
    assert code(call([1])) == INVALID_REQUEST
    assert code(call({"id": 1, "method": "x"})) == INVALID_REQUEST
    assert code(call({"jsonrpc": "2.0", "id": 1})) == INVALID_REQUEST
    assert code(call({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})) == INVALID_REQUEST
    assert code(call({"jsonrpc": "2.0", "id": 1, "method": "tools/call"})) == INVALID_REQUEST

    init = call({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})
    assert init["id"] == 1 and init["result"]["capabilities"] == {"tools": {}}
    assert call({"jsonrpc": "2.0", "method": "notifications/initialized"}) is None

    tools = call({"jsonrpc": "2.0", "id": 2, "method": "tools/list"})["result"]["tools"]
    assert [t["name"] for t in tools] == ["ping"]

    res = call({"jsonrpc": "2.0", "id": 3, "method": "tools/call",
                "params": {"name": "ping", "arguments": {"message": "hi"}}})
    assert res["result"] == {"content": [{"type": "text", "text": "pong: hi"}], "isError": False}

    assert code(call({"jsonrpc": "2.0", "id": 4, "method": "tools/call",
                      "params": {"name": "nope"}})) == INVALID_PARAMS
    assert code(call({"jsonrpc": "2.0", "id": 5, "method": "tools/call",
                      "params": {"name": "ping", "arguments": {}}})) == INVALID_PARAMS
    assert code(call({"jsonrpc": "2.0", "id": 6, "method": "bogus"})) == METHOD_NOT_FOUND
    print("ok")


if __name__ == "__main__":
    if "--self-check" in sys.argv:
        self_check()
    else:
        serve_stdio()
