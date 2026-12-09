import json
import sys
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import jsonschema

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
        {
            "jsonrpc": jsonrpc_version,
            "id": _id,
            "error": {"code": code, "message": message},
        }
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
                try:
                    jsonschema.validate(args, tool.metadata["inputSchema"])
                except jsonschema.ValidationError as exc:
                    return err(_id, INVALID_PARAMS, f"Invalid arguments: {exc.message}")
                try:
                    text = tool.handler(**args)
                except TypeError as exc:
                    ok(
                        _id,
                        {
                            "content": [{"type": "text", "text": str(exc)}],
                            "isError": True,
                        },
                    )
                return ok(
                    _id, {"content": [{"type": "text", "text": text}], "isError": False}
                )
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
            "additionalProperties": False,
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


if __name__ == "__main__":
    serve_stdio()
