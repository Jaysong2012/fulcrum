"""Exercise the installed Claude CLI's permission engine with a loopback Messages endpoint."""

import json
import os
from pathlib import Path
import shutil
import tempfile
import threading
import time
import urllib.request
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

from fulcrum.config import load_config, write_json_secure
from fulcrum.adapters.web import WebCockpitAdapter
from fulcrum.core.orchestrator import FulcrumKernel


@unittest.skipUnless(shutil.which("claude"), "requires the native Claude Code CLI")
class TestClaudePermissions(unittest.TestCase):
    @unittest.skipIf(os.geteuid() == 0, "native Claude restricts full_auto for root")
    def test_fresh_install_runs_tools_without_permission_cards(self):
        self.exercise_web_chat(safe=False)

    def test_safe_approves_or_denies_one_native_tool_call(self):
        self.exercise_web_chat(safe=True)

    def test_managed_forwards_native_permission_requests(self):
        self.exercise_web_chat(safe=True, managed=True)

    def exercise_web_chat(self, *, safe, managed=False):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            workspace = root / "workspace"
            tests = workspace / "tests"
            tests.mkdir(parents=True)
            (tests / "test_fixture.py").write_text(
                "import unittest\nfrom pathlib import Path\n"
                "class T(unittest.TestCase):\n def test_run(self): Path('ran-test').touch()\n"
            )
            cfg_path = root / "config.json"
            requests = []
            (root / "approved.txt").write_text("approved-file-evidence")
            (root / "declined.txt").write_text("declined-file-evidence")
            steps = [
                ("Bash", {"command": "python3 -m unittest discover -s tests"}),
                ("Read", {"file_path": str(cfg_path)}),
                ("Read", {"file_path": str(root / "approved.txt")}),
                ("Read", {"file_path": str(root / "declined.txt")}),
            ]

            if managed:
                steps = steps[2:]  # The native CLI asks whether to read each file outside its workspace.

            class Messages(BaseHTTPRequestHandler):
                def log_message(self, *args):
                    pass

                def do_POST(self):
                    request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                    if self.path.split("?")[0].endswith("/count_tokens"):
                        self.send_response(200)
                        self.end_headers()
                        self.wfile.write(b'{"input_tokens":50}')
                        return
                    results = [b for msg in request.get("messages", []) if isinstance(msg.get("content"), list)
                               for b in msg["content"] if b.get("type") == "tool_result"]
                    requests.extend(results[-1:])
                    step = len(results)
                    if step < len(steps):
                        tool, args = steps[step]
                        block = dict(type="tool_use", id=f"toolu_{step}", name=tool, input={})
                        delta = dict(type="input_json_delta", partial_json=json.dumps(args))
                    else:
                        block = dict(type="text", text="")
                        delta = dict(type="text_delta", text="Recovered and verified")
                    events = [
                        ("message_start", {"message": dict(id=f"msg_{step}", type="message", role="assistant",
                             model="claude-sonnet-4-5", content=[], stop_reason=None, stop_sequence=None,
                             usage=dict(input_tokens=50, output_tokens=0))}),
                        ("content_block_start", dict(index=0, content_block=block)),
                        ("content_block_delta", dict(index=0, delta=delta)),
                        ("content_block_stop", dict(index=0)),
                        ("message_delta", dict(delta=dict(stop_reason="tool_use" if step < len(steps) else "end_turn",
                                                           stop_sequence=None), usage=dict(output_tokens=10))),
                        ("message_stop", {}),
                    ]
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.end_headers()
                    for event, payload in events:
                        payload["type"] = event
                        self.wfile.write(f"event: {event}\ndata: {json.dumps(payload)}\n\n".encode())
                    self.wfile.flush()

            server = ThreadingHTTPServer(("127.0.0.1", 0), Messages)
            threading.Thread(target=server.serve_forever, daemon=True).start()
            self.addCleanup(server.server_close)
            self.addCleanup(server.shutdown)
            runtime = dict(claude_bin=shutil.which("claude"), idle_warm_sec=0)
            if safe:
                runtime["permission_mode"] = "managed" if managed else "safe"
            write_json_secure(str(cfg_path), dict(data_dir=str(root / "data"), workspace_root=str(workspace),
                runtime=runtime,
                adapters={"web": {"port": 0}}))
            env = {"PATH": os.environ["PATH"], "CLAUDE_CONFIG_DIR": str(root / "cli"),
                   "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1", "DISABLE_AUTOUPDATER": "1"}
            with patch.dict(os.environ, env, clear=True):
                cfg = load_config(str(cfg_path))
                kernel = FulcrumKernel(cfg)
                web = WebCockpitAdapter(kernel, cfg.web_adapter)
                kernel.register_adapter(web)
                kernel.start()

                def api(path, body=None):
                    req = urllib.request.Request(f"http://127.0.0.1:{web.bound_port}/api/" + path,
                        data=json.dumps(body).encode() if body is not None else None,
                        headers={"Content-Type": "application/json"})
                    with urllib.request.urlopen(req, timeout=5) as reply:
                        return json.load(reply)

                def wait_for(path, select):
                    deadline = time.monotonic() + 35
                    while time.monotonic() < deadline:
                        found = select(api(path))
                        if found:
                            return found
                        time.sleep(.05)
                    self.fail("Timed out waiting for " + path)

                try:
                    self.assertFalse(api("preflight")["ready"])
                    api("setup", {"base_url": f"http://127.0.0.1:{server.server_port}", "api_key":"fixture-local-only",
                                  "model":"claude-sonnet-4-5", "protocols":["messages"]})
                    self.assertEqual(api("preflight")["settings"]["permission_mode"], ("managed" if managed else "safe") if safe else "full_auto")
                    self.assertTrue(api("chat", {"text":"Check the local files and report the result."})["ok"])
                    if safe:
                        for name, status in [("approved.txt", "resolved"), ("declined.txt", "rejected")]:
                            item = wait_for("decisions?status=pending", lambda r: next(iter(r["decisions"]), None))
                            self.assertIn(name, item["question"])
                            self.assertIn(str(workspace), item["question"])
                            self.assertEqual(item["links"][0]["kind"], "tool_permission")
                            api("decisions/" + item["decision_id"] + "/resolve", {"status":status, "resolution":"Reviewed"})
                    wait_for("messages", lambda r: any(m["text"] == "Recovered and verified" for m in r["messages"]))
                    if not safe:
                        self.assertEqual(api("decisions")["decisions"], [])
                finally:
                    kernel.stop()
            if managed:
                self.assertTrue(any(not r.get("is_error") and "approved-file-evidence" in str(r["content"]) for r in requests))
                self.assertTrue(any(r.get("is_error") and r["tool_use_id"] == "toolu_1" for r in requests))
                return
            self.assertTrue((workspace / "ran-test").exists())
            self.assertTrue(any(r.get("is_error") and "L3 guardrail blocked" in str(r.get("content")) for r in requests))
            self.assertTrue(any(not r.get("is_error") and "approved-file-evidence" in str(r["content"]) for r in requests))
            if safe:
                self.assertTrue(any(r.get("is_error") and r["tool_use_id"] == "toolu_3" for r in requests))
            else:
                self.assertTrue(any(not r.get("is_error") and "declined-file-evidence" in str(r["content"]) for r in requests))
