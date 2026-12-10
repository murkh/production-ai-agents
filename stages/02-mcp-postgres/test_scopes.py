"""Scope enforcement check. Needs the Postgres container up. Run: python test_scopes.py"""

import json

from mcp_server import server


def call(scopes, method, params=None):
    msg = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}}
    return json.loads(server.handle_message(json.dumps(msg), scopes))["result"]


call({"read"}, "initialize")

assert len(call({"read"}, "tools/list")["tools"]) == 4
assert call(set(), "tools/list")["tools"] == []

denied = call(set(), "tools/call", {"name": "ping", "arguments": {"message": "x"}})
assert denied["isError"] and "not permitted" in denied["content"][0]["text"]

q = {"name": "read_query", "arguments": {"sql": "SELECT current_user"}}
assert json.loads(call({"read"}, "tools/call", q)["content"][0]["text"])["rows"] == [["mcp_readonly"]]
admin_user = json.loads(call({"read", "admin"}, "tools/call", q)["content"][0]["text"])["rows"]
assert admin_user != [["mcp_readonly"]], admin_user

print("ok")
