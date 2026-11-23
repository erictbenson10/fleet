"""Credential-free DSH headless + HTTP MCP compatibility probe.

Run inside the isolated, network-disconnected audit container. All model and
MCP requests terminate at loopback; no live model or production MCP is used.
"""

import base64
import json
import os
import struct
import subprocess
import threading
import time
import zlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BINARY = os.environ.get("DSH_SMOKE_BINARY", "/tmp/dsh-runtime/node_modules/.bin/dsh")
OUT = Path("/tmp/compat-results")
OUT.mkdir(exist_ok=True)
requests = []
image_run = False


def image_fixture():
    def chunk(kind, data):
        return struct.pack("!I", len(data)) + kind + data + struct.pack("!I", zlib.crc32(kind + data))

    png = (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack("!2I5B", 1, 1, 8, 6, 0, 0, 0))
           + chunk(b"IDAT", zlib.compress(b"\x00\xff\x00\x00\xff")) + chunk(b"IEND", b""))
    return {"type": "image", "mimeType": "image/png", "data": base64.b64encode(png).decode()}


def wire_images(value):
    if isinstance(value, dict):
        return int(value.get("type") == "image_url") + sum(wire_images(v) for v in value.values())
    if isinstance(value, list):
        return sum(wire_images(v) for v in value)
    return 0


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def reply(self, value, status=200):
        raw = json.dumps(value).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        self.reply({"error": "SSE stream not offered"}, 405)

    def do_DELETE(self):
        self.reply({})

    def do_POST(self):
        req = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))))
        requests.append({"path": self.path, "body": req})
        if self.path == "/mcp":
            method = req.get("method")
            if "id" not in req:
                self.reply({}, 202)
                return
            if method == "initialize":
                result = {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "fleet-compat-fixture", "version": "1"},
                }
            elif method == "tools/list":
                result = {
                    "tools": [
                        {
                            "name": "compat_probe",
                            "description": "Return a deterministic compatibility receipt.",
                            "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
                        }
                    ]
                }
            elif method == "tools/call":
                result = {"content": [{"type": "text", "text": "MCP_COMPAT_OK"}], "isError": False}
                if image_run:
                    result["content"].append(image_fixture())
            elif method in ("resources/list", "prompts/list"):
                result = {method.split("/")[0]: []}
            else:
                result = {}
            self.reply({"jsonrpc": "2.0", "id": req["id"], "result": result})
            return
        if self.path != "/v1/chat/completions":
            self.reply({"error": "unexpected endpoint"}, 404)
            return
        tools = req.get("tools", [])
        target = next((t["function"]["name"] for t in tools if "compat_probe" in t["function"]["name"]), None)
        result_count = sum(m.get("role") == "tool" for m in req.get("messages", []))
        has_result = result_count > 0
        if target and result_count < (6 if image_run else 1):
            delta = {
                "role": "assistant",
                "tool_calls": [
                    {
                        "index": 0,
                        "id": f"call_compat_{result_count + 1}",
                        "type": "function",
                        "function": {"name": target, "arguments": "{}"},
                    }
                ],
            }
            finish = "tool_calls"
        else:
            delta = {"role": "assistant", "content": "COMPAT_OK" if has_result else "NO_MCP_TOOL"}
            finish = "stop"
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Connection", "close")
        self.end_headers()
        base = {
            "id": "chatcmpl-compat",
            "object": "chat.completion.chunk",
            "created": int(time.time()),
            "model": "fleet-compat",
        }
        for item in [
            {**base, "choices": [{"index": 0, "delta": delta, "finish_reason": None}]},
            {**base, "choices": [{"index": 0, "delta": {}, "finish_reason": finish}]},
            {
                **base,
                "choices": [],
                "usage": {
                    "prompt_tokens": 100,
                    "completion_tokens": 10,
                    "total_tokens": 110,
                    "prompt_tokens_details": {"cached_tokens": 40},
                },
            },
        ]:
            self.wfile.write(("data: " + json.dumps(item) + "\n\n").encode())
        self.wfile.write(b"data: [DONE]\n\n")
        self.wfile.flush()
        self.close_connection = True


server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
base_url = f"http://127.0.0.1:{server.server_port}"
server_thread = threading.Thread(target=server.serve_forever, daemon=True)
server_thread.start()
summary = []
for case, effort, image_run in (("medium", "medium", False), ("xhigh", "xhigh", False), ("images", "medium", True)):
    home = OUT / ("home-" + case)
    profile = home / "profiles/headless"
    profile.mkdir(parents=True, exist_ok=True)
    (profile / "package.json").write_text(
        json.dumps(
            {
                "name": "fleet-compat-profile",
                "private": True,
                "dsh": {
                    "profile": {
                        "bundles": ["@deepseek-ai/dsh-base", "@deepseek-ai/dsh-headless"],
                        "patchReload": "startup",
                    }
                },
            }
        )
    )
    settings = {
        "llm-pi-ai": {
            "providers": {
                "fleet": {
                    "apiKeyEnv": "FLEET_MODEL_API_KEY",
                    "api": "openai-completions",
                    "baseURL": base_url + "/v1",
                    **({"maxRequestImages": 4} if image_run else {}),
                    "streamIdleTimeoutMs": 30000,
                    "compat": {"supportsDeveloperRole": False, "maxTokensField": "max_tokens"},
                    "reasoning": effort,
                    "models": [
                        {
                            "id": "fleet-compat",
                            "input": ["text", "image"],
                            "reasoningEfforts": {x: x for x in ["low", "medium", "xhigh"]},
                        }
                    ],
                }
            }
        },
        "agent-default-model": {"provider": "fleet", "model": "fleet-compat"},
    }
    (home / "settings.yaml").write_text(json.dumps(settings))
    (profile / "cordis.patch.yml").write_text(
        json.dumps(
            [
                {
                    "insert": [
                        {
                            "id": "mcp-fleet",
                            "name": "@deepseek-ai/dsh-mcp-client",
                            "config": {
                                "transport": "streamable-http",
                                "serverName": "fleet",
                                "url": base_url + "/mcp",
                                "headers": {"Authorization": "Bearer audit-fixture-only"},
                                "toolCallTimeoutMs": 30000,
                                "failOnStartupError": True,
                            },
                        }
                    ]
                }
            ]
        )
    )
    env = {
        **os.environ,
        "DSH_HOME": str(home),
        "DSH_TELEMETRY_DISABLED": "1",
        "DSH_PERMISSION_MODE": "danger-full-access",
        "FLEET_MODEL_API_KEY": "audit-fixture-only",
    }
    start = len(requests)
    try:
        result = subprocess.run(
            ["node", BINARY, "--profile", "headless",
             f"Call the fleet compat_probe tool {'six times' if image_run else 'once'} and then say COMPAT_OK."],
            cwd=OUT,
            env=env,
            text=True,
            capture_output=True,
            timeout=90,
        )
        (OUT / (case + ".stdout")).write_text(result.stdout)
        (OUT / (case + ".stderr")).write_text(result.stderr)
        run_requests = requests[start:]
        model_calls = [r["body"] for r in run_requests if r["path"] == "/v1/chat/completions"]
        mcp_calls = [r["body"] for r in run_requests if r["path"] == "/mcp" and r["body"].get("method") == "tools/call"]
        summary.append(
            {
                "effort": effort,
                "case": case,
                "exit_code": result.returncode,
                "stdout": result.stdout[-300:],
                "stderr_tail": result.stderr[-1800:],
                "model_calls": len(model_calls),
                "wire_efforts": [r.get("reasoning_effort") for r in model_calls],
                "mcp_calls": len(mcp_calls),
                "wire_image_counts": [wire_images(r) for r in model_calls],
                "session_files": [str(p.relative_to(home)) for p in home.rglob("*.jsonl*")],
            }
        )
    except subprocess.TimeoutExpired as e:
        summary.append({"effort": effort, "timeout": True, "stderr_tail": str(e.stderr)[-1800:]})
    (OUT / "summary.json").write_text(json.dumps(summary, indent=2))
    (OUT / "requests.json").write_text(json.dumps(requests, indent=2))
print(json.dumps(summary, indent=2))
server.shutdown()
server.server_close()
server_thread.join(timeout=5)
assert not server_thread.is_alive()
assert len(summary) == 3
for run in summary:
    assert run.get("exit_code") == 0, run
    assert run["stdout"].strip() == "COMPAT_OK", run
    assert run["mcp_calls"] == (6 if run["case"] == "images" else 1), run
    assert run["model_calls"] >= 2, run
    assert all(value == run["effort"] for value in run["wire_efforts"]), run
    assert any("session.v3.jsonl" in name for name in run["session_files"]), run
    if run["case"] == "images":
        counts = run["wire_image_counts"]
        assert counts[-6:] == [1, 2, 3, 4, 4, 4], run
        assert counts[:-6] and all(value == 0 for value in counts[:-6]), run
