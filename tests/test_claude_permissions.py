"""Exercise the installed Claude CLI's permission engine with a loopback Messages endpoint."""

import json
import os
from pathlib import Path
import shutil
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

from fulcrum.config import load_config, write_json_secure
from fulcrum.core.gateway import GatewayManager
from fulcrum.core.runtime import ClaudeCodeRuntime
from fulcrum.core.types import SessionRecord


@unittest.skipUnless(shutil.which("claude"), "requires the native Claude Code CLI")
class TestClaudePermissions(unittest.TestCase):
    def test_safe_test_command_and_hook_recovery_in_one_turn(self):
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
                    if step < 2:
                        tool, args = (("Bash", {"command": "python3 -m unittest discover -s tests"})
                                      if step == 0 else ("Read", {"file_path": str(cfg_path)}))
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
                        ("message_delta", dict(delta=dict(stop_reason="tool_use" if step < 2 else "end_turn",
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
            write_json_secure(str(cfg_path), dict(data_dir=str(root / "data"), workspace_root=str(workspace),
                runtime=dict(claude_bin=shutil.which("claude"), idle_warm_sec=0),
                gateways={"pool":[dict(id="local", base_url=f"http://127.0.0.1:{server.server_port}",
                                       api_key="fixture-local-only", model="claude-sonnet-4-5")]}))
            cfg = load_config(str(cfg_path))
            runtime = ClaudeCodeRuntime(cfg, GatewayManager(cfg))
            session = SessionRecord(task_id="local-test", seat_id=cfg.chief.id, seat_name="Assistant",
                                    session_id="1f83636c-4883-4d1f-96af-6b0d08eb3446", title="permission test",
                                    conversational=False)
            finished = threading.Event()
            outcome = []
            def complete(_session, answer, error):
                outcome.append((answer, error))
                finished.set()
            env = {"PATH": os.environ["PATH"], "CLAUDE_CONFIG_DIR": str(root / "cli"),
                   "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1", "DISABLE_AUTOUPDATER": "1"}
            with patch.dict(os.environ, env, clear=True):
                try:
                    runtime.submit(seat=cfg.chief, session=session, prompt="Run the local fixture tests.",
                                   system_prompt="Use the local fixture workspace.", work_dir=str(workspace),
                                   on_event=lambda _event: None, on_complete=complete)
                    self.assertTrue(finished.wait(35), "local Claude CLI did not finish")
                finally:
                    runtime.shutdown()
            self.assertEqual(outcome, [("Recovered and verified", False)])
            self.assertTrue((workspace / "ran-test").exists())
            self.assertTrue(any(r.get("is_error") and "L3 guardrail blocked" in str(r.get("content")) for r in requests))
