import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.error
import urllib.request
from unittest.mock import patch

from fulcrum.adapters.web import WebCockpitAdapter
from fulcrum.config import load_config, write_json_secure
from fulcrum.core.config_changes import SECRET_INPUT
from fulcrum.core.orchestrator import FulcrumKernel
from fulcrum.core.setup import _ensure_cli
from fulcrum.core.types import InboundMessage
from tests.test_orchestrator import FakeRuntime, MemoryAdapter


class ActionRuntime(FakeRuntime):
    changes = {}

    def submit(self, **turn):
        self.calls.append(turn['prompt'])
        session = turn['session']
        session.status = 'done'
        turn['on_complete'](session, json.dumps({'action': 'update_settings', 'changes': self.changes}), False)
        return 'spawn'


class QuickSetupTests(unittest.TestCase):
    def setUp(self):
        gateway_env = patch.dict(os.environ, {"ANTHROPIC_API_KEY": ""})
        gateway_env.start()
        self.addCleanup(gateway_env.stop)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.file = self.root / 'config.json'
        write_json_secure(str(self.file), {'data_dir': str(self.root / 'data'),
            'workspace_root': str(self.root / 'workspace'), 'runtime': {'claude_bin': sys.executable, 'permission_mode': 'safe'},
            'adapters': {'web': {'port': 0}}})
        self.runtime = ActionRuntime()
        self.kernel = FulcrumKernel(load_config(str(self.file)), runtime=self.runtime)
        self.web = WebCockpitAdapter(self.kernel, self.kernel.config.web_adapter)
        self.adapter = MemoryAdapter(self.kernel, {})
        self.kernel.register_adapter(self.web)
        self.kernel.register_adapter(self.adapter)
        self.kernel.start()
        self.addCleanup(self.kernel.stop)
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def api(self, endpoint, body=None):
        data = None if body is None else json.dumps(body).encode()
        request = urllib.request.Request(f'http://127.0.0.1:{self.web.bound_port}' + endpoint, data=data,
                                         headers={'Content-Type': 'application/json'})
        with self.opener.open(request, timeout=5) as response:
            return json.load(response)

    def test_three_fields_prepare_recommended_fleet_and_preserve_customizations(self):
        url = 'http://127.0.0.1:1/v1/anthropic'
        with self.assertRaisesRegex(ValueError, '模型'):
            self.kernel.quick_setup(url, 'fixture-secret-setup', '')
        out = self.api('/api/setup', {'base_url':url, 'api_key':'fixture-secret-setup', 'model':'example-flash'})
        self.assertTrue(out['preflight']['ready'])
        self.assertEqual([s['id'] for s in out['fleet']['seats']], ['chief','A','B','C'])
        self.assertEqual(out['fleet']['gateway']['pool'][0]['model'], 'example-flash')
        self.assertNotIn('fixture-secret-setup', json.dumps(out))
        self.assertTrue((self.root/'workspace').is_dir())
        self.assertEqual(self.file.stat().st_mode & 0o777, 0o600)
        self.kernel.update_settings(worker_count=0, chief_name='Custom')
        self.api('/api/setup', {'base_url':url, 'model':'another-model'})
        saved = load_config(str(self.file))
        self.assertEqual(saved.chief.name, 'Custom')
        self.assertEqual(saved.workers, [])
        self.assertEqual(saved.gateway_pool[0].model, 'another-model')
        self.assertEqual(saved.gateway_pool[0].api_key, 'fixture-secret-setup')
        with self.assertRaisesRegex(ValueError, 'API Key'):
            self.kernel.quick_setup(url + '/other', '', 'another-model')

    def test_explicit_protocols_select_native_clients_and_round_trip(self):
        url = "http://127.0.0.1:1/v1"
        for protocols, model, expected in [
            (["messages", "responses"], "first-setup", "claude-code"),
            (["responses"], "custom-model", "codex"),
            (["messages", "responses"], "custom-model", "codex"),
            (["messages"], "gpt-custom", "claude-code"),
            (["messages", "responses"], "custom-model", "claude-code"),
        ]:
            with self.subTest(protocols=protocols), patch("fulcrum.core.setup._ensure_cli", return_value=sys.executable) as ensure:
                out = self.api("/api/setup", dict(base_url=url, api_key="fixture", model=model, protocols=protocols))
                engines = ["claude-code" if p == "messages" else "codex" for p in protocols]
                self.assertEqual([c.args[1] for c in ensure.call_args_list], engines)
                self.assertTrue(out["preflight"]["ready"])
                self.assertEqual({s["runtime_provider"] for s in out["fleet"]["seats"]}, {expected})
                self.assertEqual(self.api("/api/preflight")["settings"]["quick_gateway"]["protocols"], protocols)
                saved = load_config(str(self.file))
                self.assertEqual(saved.gateway_pool[0].protocols, protocols)
                self.assertNotIn("provider", json.loads(self.file.read_text())["gateways"]["pool"][0])
                for engine in engines:
                    field = "claude_bin" if engine == "claude-code" else "codex_bin"
                    self.assertEqual(saved.runtime[field], sys.executable)
        self.ask("把 B 切到 Codex", {"fleet.workers.B.runtime_provider": "codex"})
        with patch("fulcrum.core.setup._ensure_cli", return_value=sys.executable):
            self.kernel.quick_setup(url, "", model, ["responses", "messages"])
        saved = load_config(str(self.file))
        self.assertEqual(saved.runtime["provider"], "claude-code")
        self.assertEqual(saved.get_seat("B").runtime_provider, "codex")
        self.assertEqual(saved.gateway_pool[0].api_key, "fixture")

    def test_invalid_protocols_and_failed_second_install_leave_configuration_intact(self):
        original = self.file.read_bytes()
        request = dict(id="primary", base_url="https://gateway.example/v1", api_key="fixture", model="custom-model")
        for endpoint in ("/api/setup", "/api/gateways"):
            with patch("fulcrum.core.setup._ensure_cli") as ensure:
                for invalid in ([], None, ["chat"], ["messages", "unknown"], "responses", {}):
                    with self.subTest(endpoint=endpoint, protocols=invalid), self.assertRaises(urllib.error.HTTPError) as err:
                        self.api(endpoint, dict(request, protocols=invalid))
                    self.assertEqual(err.exception.code, 400)
                ensure.assert_not_called()
            with patch("fulcrum.core.setup._ensure_cli", side_effect=[sys.executable, ValueError("安装失败")]):
                with self.assertRaises(urllib.error.HTTPError) as err:
                    self.api(endpoint, dict(request, protocols=["messages", "responses"]))
                self.assertEqual(err.exception.code, 400)
            self.assertEqual(original, self.file.read_bytes())
            self.assertEqual(self.kernel.config.gateway_pool[0].protocols, ["messages"])

    def test_protocol_edits_from_gateway_form_and_approved_chat(self):
        (self.root / "workspace").mkdir()
        protocols = ["messages", "responses"]
        with patch("fulcrum.core.setup._ensure_cli", return_value=sys.executable) as ensure:
            form = self.api("/api/gateways", dict(id="primary", base_url="https://gateway.example/v1",
                            api_key="fixture", model="custom", protocols=["messages"]))
            self.assertEqual(form["gateway"]["pool"][0]["protocols"], ["messages"])
            ensure.reset_mock()
            self.ask("主网关也支持 Responses", {"gateways.pool.primary.protocols": protocols})
            item, = self.kernel.store.list_decisions("pending")
            ensure.assert_not_called()
            self.api(f"/api/decisions/{item.decision_id}/resolve", {"resolution": "确认"})
            self.assertEqual([c.args[1] for c in ensure.call_args_list], ["claude-code", "codex"])
        self.assertEqual(self.api("/api/preflight")["settings"]["quick_gateway"]["protocols"], protocols)
        self.ask("用 B 测试 Codex", {"fleet.workers.B.runtime_provider": "codex"})
        saved = load_config(str(self.file))
        self.assertEqual(saved.runtime["codex_bin"], sys.executable)
        self.assertEqual(saved.get_seat("B").runtime_provider, "codex")
        self.assertEqual(saved.gateway_pool[0].protocols, protocols)

    def test_missing_cli_installs_in_private_prefix_and_reuses_binary(self):
        cfg = self.kernel.config
        prefix = self.root/'data'/'cli'
        expected = prefix/'bin'/'claude'
        def install(args, **kwargs):
            self.assertEqual(args[-1], '@anthropic-ai/claude-code')
            self.assertEqual(args[args.index('--prefix')+1], str(prefix))
            expected.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(sys.executable, expected)
            return subprocess.CompletedProcess(args, 0)
        with patch('fulcrum.core.setup.detect_cli_binary', side_effect=lambda n,p: p if p==str(expected) and expected.exists() else None), \
             patch('fulcrum.core.setup.shutil.which', return_value='/usr/bin/npm'), \
             patch('fulcrum.core.setup.subprocess.run', side_effect=install) as npm:
            self.assertEqual(_ensure_cli(cfg,'claude-code'), str(expected))
            self.assertEqual(_ensure_cli(cfg,'claude-code'), str(expected))
            npm.assert_called_once()

    def ask(self, text, changes, owner=True, seat='chief'):
        self.runtime.changes = changes
        self.kernel.handle_inbound(InboundMessage(source='memory', channel_id='chat', target_seat=seat, text=text, is_owner=owner))
        self.kernel._deliveries["memory"].queue.join()
        return self.adapter.sent[-1].text

    def test_chat_changes_persist_and_signed_secret_never_enters_transcript(self):
        (self.root/'workspace').mkdir()
        changes = {'worker_count': 2, 'fleet.workers.A.role': '测试负责人', 'runtime.max_planning_turns':20}
        receipt = self.ask('把工作席位调到两个，让 A 做测试。规划预算给 20 轮。', changes)
        self.assertIn('配置已保存', receipt)
        saved = load_config(str(self.file))
        self.assertEqual((len(saved.workers), saved.workers[0].role, saved.runtime['max_planning_turns']), (2,'测试负责人',20))
        self.ask('只读来源', {'worker_count':0}, owner=False)
        self.ask('工作席位', {'worker_count':0}, seat='A')
        self.assertEqual(len(self.kernel.config.workers), 2)
        self.ask('换主网关密钥', {'gateways.pool.primary.api_key': SECRET_INPUT})
        item, = self.kernel.store.list_decisions('pending')
        self.assertFalse(self.kernel.config.gateway_pool[0].api_key)
        value = 'fixture-rotated-private-value'
        self.api(f'/api/decisions/{item.decision_id}/resolve', {'resolution':'授权', 'private':{'gateways.pool.primary.api_key':value}})
        self.assertEqual(load_config(str(self.file)).gateway_pool[0].api_key, value)
        self.assertNotIn(value, json.dumps(self.api('/api/overview')))
        self.assertNotIn(value, json.dumps(self.api('/api/messages?seat_id=chief')))
        self.ask('查一下状态', {'node_name':'test-node'})
        self.assertNotIn(value, self.runtime.calls[-1])
        self.assertEqual(self.kernel.store.pending_continuations(), [])

    def test_approved_gateway_removal_releases_seat_preference(self):
        (self.root / "workspace").mkdir()
        for gid in ("primary", "backup"):
            self.kernel.gateway.upsert_gateway(gateway_id=gid, label=gid,
                base_url=f"https://{gid}.example", api_key="fixture", model="custom")
        self.kernel.update_settings(chief={"gateway_id": "primary"})
        self.ask("删除主网关", {"gateways.pool.primary": None})
        item, = self.kernel.store.list_decisions("pending")
        self.assertEqual(self.kernel.config.chief.gateway_id, "primary")
        self.api(f"/api/decisions/{item.decision_id}/resolve", {"resolution": "确认"})
        saved = json.loads(self.file.read_text())
        self.assertEqual(saved["fleet"]["chief"]["gateway_id"], "")
        self.assertEqual([g["id"] for g in saved["gateways"]["pool"]], ["backup"])

    def test_chat_gateway_move_requests_a_private_key_in_the_original_conversation(self):
        (self.root / "workspace").mkdir()
        self.kernel.gateway.upsert_gateway(gateway_id="primary", label="Main", base_url="https://one.example",
            api_key="fixture-one", extra_env={"OPENAI_API_KEY": "fixture-override"})
        self.ask("更换主网关地址", {"gateways.pool.primary.base_url": "https://two.example"})
        item, = self.kernel.store.list_decisions("pending")
        link = next(link for link in item.links if link.get("kind") == "config_change")
        self.assertEqual(link["private_fields"], ["gateways.pool.primary.api_key"])
        self.assertEqual(self.kernel.config.gateways["primary"].base_url, "https://one.example")
        self.api(f"/api/decisions/{item.decision_id}/resolve", {"resolution": "批准",
            "private": {"gateways.pool.primary.api_key": "fixture-two"}})
        saved = load_config(str(self.file)).gateways["primary"]
        self.assertEqual((saved.base_url, saved.api_key, saved.extra_env), ("https://two.example", "fixture-two", {}))
        self.assertNotIn("fixture-two", json.dumps(self.api("/api/messages")))

    def test_decline_stale_approval_and_invalid_patch_preserve_configuration(self):
        (self.root/'workspace').mkdir()
        changes = {'runtime.l3_guardrails':False}
        self.ask('调整防护策略', changes)
        item, = self.kernel.store.list_decisions('pending')
        self.ask('重命名节点', {'node_name':'renamed'})
        with self.assertRaisesRegex(ValueError,'已变化'):
            self.kernel.resolve_decision(item.decision_id, resolution='确认')
        self.kernel.resolve_decision(item.decision_id, resolution='保留防护', status='rejected')
        self.assertTrue(self.kernel.config.runtime['l3_guardrails'])
        original=self.file.read_bytes()
        receipt=self.ask('非法字段', {'worker_count':0,'runtime.unknown':4})
        self.assertIn('未知配置项', receipt)
        self.assertEqual(self.file.read_bytes(), original)

    def test_goal_settings_and_durable_authorization(self):
        goal = self.kernel.goals.create('更改工单的角色和运行策略')
        with self.kernel._dispatch_lock:
            self.kernel.goals._apply_action(goal,json.dumps({'action':'update_settings','changes':{'fleet.workers.B.role':'review'}}))
            self.assertEqual(self.kernel.config.workers[1].role,'review')
            self.kernel.goals._apply_action(goal,json.dumps({'action':'update_settings','changes':{'runtime.permission_mode':'read_only'}}))
            self.kernel.goals._save(goal)
            self.kernel.goals._advance_locked(goal)
            decision_id=goal['decisions'][-1]['id']
            self.kernel.resolve_decision(decision_id,resolution='确认')
            self.assertEqual(self.kernel.config.runtime['permission_mode'],'read_only')
            self.kernel.goals._advance_locked(goal)
            self.assertEqual(goal['status'],'queued')

    def test_daemon_rebinds_after_approval_and_recovers_on_bind_failure(self):
        (self.root / 'workspace').mkdir()
        def free_port():
            with socket.socket() as s:
                s.bind(('127.0.0.1', 0))
                return s.getsockname()[1]
        initial = self.web.bound_port
        with socket.socket() as occupied:
            occupied.bind(('127.0.0.1', 0))
            occupied.listen()
            other = free_port()
            self.ask('修改 Web 端口', {'adapters.web.port':occupied.getsockname()[1]})
            failed, = self.kernel.store.list_decisions('pending')
            self.ask('改用新端口', {'adapters.web.port':other})
            valid = next(d for d in self.kernel.store.list_decisions('pending') if d.decision_id != failed.decision_id)
            self.kernel.stop()
            daemon = subprocess.Popen([sys.executable, '-m', 'fulcrum', '--config', str(self.file), 'serve', '--port', str(initial)],
                                      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            def http(port, path, body=None):
                request = urllib.request.Request(f'http://127.0.0.1:{port}'+path,
                    data=json.dumps(body).encode() if body else None, headers={'Content-Type':'application/json'})
                with self.opener.open(request, timeout=2) as response:
                    return json.load(response)
            def wait(port, message=''):
                for _ in range(60):
                    try:
                        if http(port, '/api/health')['ok'] and (not message or
                                message in str(http(port, '/api/overview')['audits'])):
                            return
                    except OSError:
                        pass
                    time.sleep(.1)
                self.fail(f'service did not become ready at port {port}')
            try:
                wait(initial)
                http(initial, f'/api/decisions/{failed.decision_id}/resolve', {'resolution':'批准'})
                wait(initial, '已恢复')
                self.assertEqual(load_config(str(self.file)).web_adapter['port'], 0)
                http(initial, f'/api/decisions/{valid.decision_id}/resolve', {'resolution':'批准'})
                wait(other, '已使用新配置')
                self.assertEqual(load_config(str(self.file)).web_adapter['port'], other)
            finally:
                daemon.terminate()
                daemon.wait(timeout=10)
