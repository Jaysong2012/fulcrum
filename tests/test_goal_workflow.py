"""Exercise the public Web workflow using real subprocesses with deterministic local CLI fixtures."""

import concurrent.futures
from dataclasses import replace
import json
import os
from pathlib import Path
import subprocess
import sqlite3
import tempfile
import threading
from unittest import mock
import time
import unittest
import urllib.error
import urllib.request

from fulcrum.adapters.web import WebCockpitAdapter
from fulcrum.config import load_config, write_json_secure
from fulcrum.core.goals import CHARTER, SOLO_CHARTER, WORKER_CHARTER, extract_action_object
from fulcrum.core.orchestrator import FulcrumKernel


CLI = r'''#!/usr/bin/env python3
import json, os, subprocess, sys, time
from pathlib import Path

def turn(prompt, system):
    if 'following JSON interface' not in system:
        if prompt.startswith('chat handoff:'):
            return json.dumps({'action':'delegate'})
        if 'progress only' in prompt:
            return prompt
        root = Path(os.environ['FULCRUM_CONFIG']).parent
        def wait_file(name):
            deadline = time.monotonic() + 7
            while not (root / name).is_file():
                if time.monotonic() >= deadline:
                    raise ValueError('timed out at ' + name)
                time.sleep(.01)
        if 'seed baseline' in prompt:
            Path('baseline').write_text('uncommitted')
            return 'seeded'
        if 'write primary' in prompt or 'write sibling' in prompt:
            assert Path('baseline').read_text() == 'uncommitted'
            side = 'primary' if 'write primary' in prompt else 'sibling'
            Path(side).write_bytes(b'line\x00' + side.encode())
            if 'conflict case' in prompt:
                Path('evidence.txt').write_text(side)
            (root / side).touch()
            wait_file('sibling' if side == 'primary' else 'primary')
            return side
        if 'reconcile evidence' in prompt:
            assert Path('evidence.txt').read_text() == 'primary'
            child = Path(prompt.split('Inspect ')[1].split(' against fork tree')[0])
            assert (child/'evidence.txt').read_text() == 'sibling'
            Path('evidence.txt').write_text('primary + sibling')
            Path('sibling').write_bytes((child/'sibling').read_bytes())
            return 'verified combined evidence'
        if 'inspect combined' in prompt:
            assert Path('primary').read_bytes() == b'line\x00primary'
            assert Path('sibling').read_bytes() == b'line\x00sibling'
            (root / 'verifying').touch()
            wait_file('finish')
            return 'verified both artifacts'
        if 'pause worker' in prompt:
            time.sleep(15)
        if 'temporary failure' in prompt:
            raise ValueError('fixture failure')
        if 'step1 write patch' in prompt:
            Path('patched.txt').write_text('patched-v2')
            return 'Wrote patched.txt in ' + str(Path.cwd()) + ' · ' + ('X' * 5200)
        if 'step2 verify patch' in prompt:
            return 'Step2 saw: ' + Path('patched.txt').read_text() + ' in ' + str(Path.cwd())
        if 'parallel hold' in prompt:
            time.sleep(0.25)
            return 'Parallel worker ran in ' + str(Path.cwd())
        return 'Verified ' + Path('evidence.txt').read_text().strip() + ' · ' + system.splitlines()[0]
    goal = json.loads(prompt)
    if '采购建议' in goal['brief']:
        if not goal['decisions']:
            return json.dumps({'action':'decision','question':'交期和价格哪个优先？',
                               'recommend':'价格优先','alternatives':'交期优先'})
        assert goal['decisions'][-1]['resolution'] == '交期优先'
        return json.dumps({'action':'complete','result':'建议选乙，报价 120 元，周一到货。'})
    if goal['brief'].startswith('hold planner') and not goal['decisions']:
        root = Path(os.environ['FULCRUM_CONFIG']).parent
        (root / goal['brief']).touch()
        deadline = time.monotonic() + 8
        while not (root / 'release planners').exists() and time.monotonic() < deadline:
            time.sleep(.02)
    if 'solo edit' in goal['brief']:
        assert '"action":"dispatch"' not in system
        if not goal.get('worktrees'):
            return json.dumps({'action':'worktree','repo':'client'})
        Path('solo-result').write_text('verified')
        return json.dumps({'action':'complete','result':'isolated','evidence':str(Path.cwd()/'solo-result')})
    if 'planning loop' in goal['brief']:
        if goal.get('recovery') and not any(t['status'] == 'done' for t in goal['tasks']):
            return json.dumps({'action':'dispatch','tasks':[{'worker':'B','title':'Review','prompt':'verify the server'}]})
        if goal.get('recovery'):
            return json.dumps({'action':'complete','result':'reviewed','evidence':'previous reports'})
        return json.dumps({'action':'dispatch','tasks':[{'worker':'B','title':'Inspect','prompt':'temporary failure'}]})
    if 'retry after quota' in goal['brief']:
        granted = [sys.argv[i+1] for i, arg in enumerate(sys.argv) if arg == '--add-dir']
        data = Path(os.environ['FULCRUM_CONFIG']).parent / 'data'
        assert str(data/'reports') in granted and str(data/'tasks') not in granted
        with (data/'attempts').open('a') as attempts:
            attempts.write('attempt\n')
        return 'Hourly quota exceeded, please retry next hour'
    if 'nested example' in goal['brief']:
        return '1. Analysis complete.\n' + json.dumps({
            'action':'authorization', 'question':'Release?', 'recommend':'Hold until authorized',
            'draft':{'action':'complete', 'result':'Example only', 'evidence':'Example'}
        }) + '\nFinished planning.'
    if 'parallel integration' in goal['brief']:
        tasks = goal['tasks']
        if not tasks:
            return json.dumps({'action':'dispatch','tasks':[{'repo':'client','title':'Seed','prompt':'seed baseline'}]})
        if len(tasks) == 1:
            return json.dumps({'action':'dispatch','tasks':[
                {'worker':'A','repo':'client','title':'One','prompt':'write primary'},
                {'worker':'B','repo':'client','title':'Two','prompt':'write sibling'}]})
        if 'conflict case' in goal['brief'] and len(tasks) == 3:
            if not goal.get('format_correction'):
                return json.dumps({'action':'complete','result':'premature','evidence':'unchecked'})
            return json.dumps({'action':'dispatch','tasks':[{'worker':'A','integrates':tasks[2]['id'],
                               'title':'Integrate','prompt':'reconcile evidence'}]})
        if tasks[-1]['title'] != 'Verify':
            return json.dumps({'action':'dispatch','tasks':[{'worker':'B','repo':'client','title':'Verify','prompt':'inspect combined'}]})
        return json.dumps({'action':'complete','result':tasks[-1]['result'],'evidence':'verified combined workspace'})
    if 'oversized' in goal['brief']:
        raise ValueError('prompt is too long')
    if 'multi-step repo continuity' in goal['brief']:
        if not goal['tasks']:
            return 'Inspecting repositories first.\n\n```json\n' + json.dumps({
                'action': 'dispatch',
                'tasks': [{'worker': 'auto', 'repo': 'client', 'title': 'Patch client', 'prompt': 'step1 write patch'}]
            }) + '\n```'
        if len(goal['tasks']) == 1:
            assert goal['tasks'][0].get('result_truncated') is True, 'Large report should be compacted in Chief context'
            return 'Step 1 done, running verification on same worktree:\n' + json.dumps({
                'action': 'dispatch',
                'tasks': [{'worker': 'B', 'repo': 'client', 'title': 'Verify client', 'prompt': 'step2 verify patch'}]
            })
        return 'All verified.\n```json\n' + json.dumps({
            'action': 'complete',
            'result': goal['tasks'][-1]['result'],
            'evidence': goal['tasks'][0].get('report_path', ''),
        }) + '\n```'
    if 'parallel same repo' in goal['brief']:
        if not goal['tasks']:
            return json.dumps({
                'action': 'dispatch',
                'tasks': [
                    {'worker': 'A', 'repo': 'client', 'title': 'Parallel 1', 'prompt': 'parallel hold 1'},
                    {'worker': 'B', 'repo': 'client', 'title': 'Parallel 2', 'prompt': 'parallel hold 2'},
                ],
            })
        return json.dumps({
            'action': 'complete',
            'result': 'Both parallel tasks succeeded',
            'evidence': f"{goal['tasks'][0]['workspace']} | {goal['tasks'][1]['workspace']}",
        })
    if 'pause worker' in goal['brief'] and not goal['tasks']:
        return json.dumps({'action':'dispatch','tasks':[{'worker':'A','repo':'client','title':'Check changes','prompt':'pause worker'}]})
    if 'interrupt' in goal['brief'] and not goal.get('recovery'):
        time.sleep(15)
    if 'bad response' in goal['brief']:
        return 'malformed action'
    if not goal['tasks'] and goal['workers']:
        return json.dumps({'action':'dispatch', 'tasks':[
            {'worker':'A','repo':'client','title':'Client tests','prompt':'check the client'},
            {'worker':'B','title':'Server tests','prompt':'temporary failure'}]})
    if any(j['status']=='failed' for j in goal['tasks']) and len(goal['tasks'])==2:
        return json.dumps({'action':'dispatch','tasks':[{'worker':'B','title':'Retry','prompt':'verify the server'}]})
    if 'internal only' in goal['brief'] and all(w['permission_mode'] and w['runtime_provider'] for w in goal['workers']):
        return json.dumps({'action':'complete','result':'Reviewed both components','evidence':goal['tasks'][-1]['result']})
    if not goal['decisions']:
        if 'choose target' in goal['brief']:
            return json.dumps({'action':'decision','question':'Which target?', 'recommend':'Desktop', 'alternatives':'Mobile'})
        return json.dumps({'action':'authorization','question':'Publish this verified build?', 'recommend':'Publish build 7'})
    if not goal['workers']:
        report = Path.cwd() / 'component-report.txt'
        check = subprocess.run(['cat', report.name], capture_output=True, text=True)
        assert check.stdout == 'component test reports'
        if '-p' in sys.argv:
            emit({'type':'assistant','message':{'content':[{'type':'tool_use','name':'Bash','id':'check',
                  'input':{'command':'cat component-report.txt'}}]}})
            emit({'type':'user','message':{'content':[{'type':'tool_result','tool_use_id':'check',
                  'is_error':bool(check.returncode)}]}})
        else:
            emit({'type':'item.completed','item':{'type':'command_execution','command':'cat component-report.txt',
                                                  'exit_code':check.returncode}})
    return json.dumps({'action':'complete','evidence':'component test reports','result':'Delivered build 7. Owner said: ' + goal['decisions'][-1]['resolution']
                       + ' · ' + Path.cwd().name + ' · ' + system.splitlines()[0]})

def emit(obj):
    print(json.dumps(obj), flush=True)

if '--version' in sys.argv:
    print('fixture 1')
elif '-p' in sys.argv:
    system = sys.argv[sys.argv.index('--append-system-prompt')+1]
    for line in sys.stdin:
        prompt = json.loads(line)['message']['content']
        try:
            result = turn(prompt, system)
            error = False
        except ValueError as exc:
            result, error = str(exc), True
        emit({'type':'result','result':result,'is_error':error,'queued_turn_count':0})
else:
    assert sys.argv[-1] == '-'
    raw = sys.stdin.read()
    saved = Path(os.environ['FULCRUM_CONFIG']).parent / (os.environ['FULCRUM_TASK_ID'] + '.charter')
    if raw.startswith('[System Charter]\n'):
        system, prompt = raw.split('[User Instruction]\n', 1)
        saved.write_text(system)
    else:
        assert 'resume' in sys.argv
        system, prompt = saved.read_text(), raw
    emit({'type':'thread.started','thread_id':'fixture-session'})
    print('fixture runtime key=' + os.getenv('OPENAI_API_KEY',''), file=sys.stderr)
    emit({'type':'item.completed','item':{'type':'agent_message','text':'Checking workspace'}})
    if prompt == 'inspect current charter':
        mode = 'resume' if 'resume' in sys.argv else 'spawn'
        sent = 'refreshed' if raw.startswith('[System Charter]\n') else 'reused'
        result = f'{mode} {sent}\n{system}'
    else:
        result = turn(prompt,system.replace('[System Charter]\n','',1))
    emit({'type':'item.completed','item':{'type':'agent_message','text':result}})
    emit({'type':'turn.completed'})
'''


class TestGoalWorkflow(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.root = root
        cli = root / 'fixture-cli'
        cli.write_text(CLI)
        cli.chmod(0o700)
        self.assistant_dir = root / 'assistant-workspace'
        self.worker_dir = root / 'worker'
        self.server_dir = root / 'server'
        for directory in (self.assistant_dir, self.worker_dir, self.server_dir):
            directory.mkdir()
        (self.assistant_dir / 'component-report.txt').write_text('component test reports')
        (self.server_dir / 'evidence.txt').write_text('server tests')
        repo = self.worker_dir / 'client'
        subprocess.run(['git', 'init', '-q', str(repo)], check=True)
        (repo / 'evidence.txt').write_text('client tests')
        subprocess.run(['git', '-C', str(repo), 'add', 'evidence.txt'], check=True)
        subprocess.run(['git', '-C', str(repo), '-c', 'user.name=Fixture', '-c', 'user.email=test@example.invalid',
                        '-c', 'core.hooksPath=/dev/null', '-c', 'commit.gpgSign=false',
                        'commit', '-qm', 'fixture'], check=True)
        self.cfg_path = str(root / 'config.json')
        self.key = 'fixture-super-secret-000'
        write_json_secure(self.cfg_path, {
            'data_dir': str(root / 'data'), 'workspace_root': str(root), 'worktrees_root': str(root/'worktrees'),
            'runtime': {'provider':'codex','codex_bin': str(cli), 'claude_bin':str(cli), 'idle_warm_sec':0},
            'gateways': {'pool':[{'id':'test','provider':'both','model':'test','base_url':'http://127.0.0.1', 'api_key':self.key}]},
            'adapters': {'web':{'host':'127.0.0.1','port':0,'auth_token':'fixture-owner'}},
            'fleet': {'chief': {'workspace':str(self.assistant_dir), 'system_prompt':'Assistant {seat_name}'},
                      'workers': [{'id':'A','workspace':str(self.worker_dir),'system_prompt':'Client reviewer'},
                                  {'id':'B','workspace':str(self.server_dir),'runtime_provider':'claude-code',
                                   'system_prompt':'Server reviewer'}]},
        })
        self.start()
        self.addCleanup(lambda: self.kernel.stop())

    def start(self):
        config = load_config(self.cfg_path)
        self.kernel = FulcrumKernel(config)
        web = WebCockpitAdapter(self.kernel, config.web_adapter)
        self.kernel.register_adapter(web)
        self.kernel.start()
        self.url = f'http://127.0.0.1:{web.bound_port}'

    def api(self, path, body=None):
        request = urllib.request.Request(self.url + '/api/' + path,
            data=None if body is None else json.dumps(body).encode(),
            headers={'Content-Type':'application/json','Authorization':'Bearer fixture-owner'})
        with urllib.request.urlopen(request, timeout=5) as response:
            return json.load(response)

    def until(self, gid, status):
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            goal = next(g for g in self.api('goals')['goals'] if g['id'] == gid)
            if goal['status'] == status:
                return goal
            time.sleep(.03)
        self.fail(f'Expected {status}, got {goal}')

    def test_parallel_work_replan_authorize_and_deliver_after_restart(self):
        sent = []
        self.kernel.event_bus.subscribe_callback('message.outbound', sent.append)
        payload = {'brief':'Verify both components','boundary':'Ask me before release','request_id':'components'}
        gid = self.api('goals', payload)['goal']['id']
        self.assertEqual(self.api('goals', payload)['goal']['id'], gid)
        goal = self.until(gid, 'waiting')
        self.assertEqual([j['status'] for j in goal['tasks']], ['done','failed','done'])
        self.assertIn('Verified client tests · Client reviewer', goal['tasks'][0]['result'])
        self.assertIn('Verified server tests · Server reviewer', goal['tasks'][2]['result'])
        self.assertTrue(goal['tasks'][0]['worktrees']['client']['worktree_path'])
        self.assertFalse(sent)
        self.assertEqual(self.api('messages')['messages'], [])
        did = goal['decisions'][-1]['id']
        note = self.api(f'goals/{gid}/notes', {'text':'Include evidence', 'request_id':'note-1'})['goal']
        self.assertEqual(note['status'], 'waiting')
        self.kernel.stop()
        self.start()
        decision = self.api('decisions?status=pending')['decisions'][0]
        self.assertEqual(decision['decision_id'], did)
        self.assertEqual(decision['links'], [{'goal_id': gid, 'kind':'authorization'}])
        def approve(_):
            try:
                self.api(f'decisions/{did}/resolve', {'resolution':'Release build 7'})
                return 200
            except urllib.error.HTTPError as ex:
                return ex.code
        with concurrent.futures.ThreadPoolExecutor(2) as executor:
            self.assertEqual(sorted(executor.map(approve, range(2))), [200,400])
        result = self.until(gid, 'completed')['result']
        self.assertIn('Release build 7', result)
        self.assertIn('assistant-workspace · Assistant Personal Assistant', result)
        for log in (self.root/'data'/'tasks').rglob('*.log'):
            self.assertNotIn(self.key, log.read_text())
        self.assertEqual(len(self.api('audits')['audits']), 1)

    def test_seat_instructions_preserve_the_entire_builtin_prompt(self):
        file = self.root / 'seat.md'
        file.write_text('File instructions for {seat_name} on {task_id}')
        chief, worker = self.kernel.config.chief, self.kernel.config.workers[0]
        for seat, charter in ((chief, ''), (chief, CHARTER), (chief, SOLO_CHARTER), (worker, ''), (worker, WORKER_CHARTER)):
            default = replace(seat, system_prompt='', system_prompt_file='')
            def render(profile):
                return self.kernel.build_system_prompt(profile, 'review', work_dir=str(self.server_dir), charter=charter)
            builtin = render(default)
            for inline, source in (('', 'File'), ('Inline instructions for {seat_name} on {task_id}', 'Inline')):
                with self.subTest(seat=seat.id, mode=charter.splitlines()[:1], source=source):
                    prompt = render(replace(default, system_prompt=inline, system_prompt_file=str(file)))
                    self.assertIn(builtin, prompt)
                    self.assertIn(f'{source} instructions for {seat.name} on review', prompt)
                    if inline:
                        self.assertNotIn('File instructions', prompt)

    def test_resumed_codex_chat_receives_changed_file_and_keeps_its_kernel_rules(self):
        file = self.root / 'seat.md'
        file.write_text('Review documentation.')
        self.api('settings', {'workers': [{'id':'A', 'system_prompt':'', 'system_prompt_file':str(file)}]})
        for turn, (status, instruction) in enumerate([
            ('spawn refreshed', 'Review documentation.'), ('resume reused', 'Review documentation.'),
            ('resume refreshed', 'Review tests.'), ('resume refreshed', 'Review tests.')
        ], 1):
            if turn == 3:
                file.write_text(instruction)
            if turn == 4:
                self.kernel.stop()
                self.start()
            self.api('chat', {'seat_id':'A', 'text':'inspect current charter'})
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                replies = [m for m in self.api('messages?seat_id=A')['messages'] if m['direction'] == 'out']
                if len(replies) == turn:
                    break
                time.sleep(.02)
            else:
                self.fail('Missing reply from Codex')
            reply = replies[-1]['text']
            self.assertIn(status, reply.splitlines())
            self.assertIn(instruction, reply)
            self.assertIn("Work within the owner's requested scope", reply)

    def test_read_only_chat_handoff_and_resumed_live_digest(self):
        self.api('settings', {'worker_count':0, 'chief':{'permission_mode':'read_only'}})
        request = 'chat handoff: ask me before release'
        response = self.api('chat', {'seat_id':'chief', 'text':request})
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline and not self.kernel.store.list_goals():
            time.sleep(.03)
        goal = self.kernel.store.list_goals()[0]
        waiting = self.until(goal['id'], 'waiting')
        self.assertEqual(goal['brief'], request)
        self.assertEqual(goal['channel_id'], 'web:chief')
        while time.monotonic() < deadline and not self.api('decisions?status=pending')['decisions']:
            time.sleep(.03)
        follow = self.api('chat', {'seat_id':'chief','text':'progress only'})
        self.assertEqual(response['task_id'], follow['task_id'])
        did = waiting['decisions'][0]['id']
        while time.monotonic() < deadline:
            if any(did in m['text'] for m in self.api('messages')['messages'] if m['direction'] == 'out'):
                break
            time.sleep(.03)
        else:
            self.fail('Resumed chief did not receive the current pending decision')

        history = "messages?seat_id=chief&source=web&channel_id=web:chief"
        cards = [m for m in self.api(history)["messages"] if m["metadata"].get("decision_id") == did]
        self.assertEqual(len(cards), 1)
        self.assertIn(waiting["decisions"][0]["question"], cards[0]["text"])
        self.api(f"decisions/{did}/resolve", {"resolution": "Release build 7"})
        self.until(goal["id"], "completed")
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            delivery = [m for m in self.api(history)["messages"] if m["task_id"] == goal["id"] and m["kind"] == "reply"]
            if delivery:
                break
            time.sleep(.03)
        self.assertEqual(len(delivery), 1)
        self.assertIn("Delivered build 7", delivery[0]["text"])
        self.assertIn("component test reports", delivery[0]["text"])

    def test_text_delivery_after_owner_choice_in_original_chat(self):
        self.api('chat', {'text':'/goal 甲报价 100 元周三到，乙报价 120 元周一到。请写采购建议。'})
        gid = self.api('goals')['goals'][0]['id']
        waiting = self.until(gid, 'waiting')
        did = waiting['decisions'][-1]['id']
        self.kernel.stop()
        self.start()
        self.api('chat', {'text':f'/approve {did} 交期优先'})
        done = self.until(gid, 'completed')
        self.assertEqual(done['tasks'], [])
        self.assertFalse(done.get('worktrees'))
        self.assertEqual(done['evidence_records'], [])
        self.assertEqual(self.kernel.store.goal_checks(gid), [])
        messages = self.api('messages?source=web&channel_id=web:chief')['messages']
        self.assertEqual([m['text'] for m in messages if m['task_id'] == gid and m['kind'] == 'reply'],
                         ['建议选乙，报价 120 元，周一到货。'])

    def test_two_live_planners_and_chat_keep_separate_warm_processes(self):
        self.api('settings', {'chief': {'runtime_provider':'claude-code'}, 'worker_count':0, 'idle_warm_sec':60})
        first, second = [self.api('goals', {'brief':'hold planner ' + n})['goal']['id'] for n in ('1', '2')]
        deadline = time.monotonic() + 6
        while not all((self.root / ('hold planner ' + n)).exists() for n in ('1', '2')):
            self.assertLess(time.monotonic(), deadline)
            time.sleep(.02)
        handles = self.kernel.runtime.claude._handles
        def planner_handle(gid):
            return next(h for h in handles.values() if h.session.source_adapter == 'kernel' and h.session.channel_id == gid)
        pids = {gid: planner_handle(gid).proc.pid for gid in (first, second)}
        self.assertNotEqual(pids[first], pids[second])
        self.api('chat', {'text':'progress only'})
        while not any(m['direction'] == 'out' and first in m['text'] for m in self.api('messages')['messages']):
            self.assertLess(time.monotonic(), deadline)
            time.sleep(.02)
        (self.root / 'release planners').touch()
        for gid in (first, second):
            request = self.until(gid, 'waiting')['decisions'][-1]['id']
            self.api('decisions/' + request + '/resolve', {'resolution':'approved'})
            self.until(gid, 'completed')
            self.assertEqual(planner_handle(gid).proc.pid, pids[gid])
        self.assertTrue(any(h.seat.is_chief and h.session.conversational for h in handles.values()))

    def test_solo_git_workspace_and_repo_selection(self):
        repo = self.worker_dir/'client'
        for workspace, expected_rounds in [(repo, 1), (self.worker_dir, 2)]:
            with self.subTest(workspace=workspace):
                self.api('settings', {'worker_count':0, 'chief':{'workspace':str(workspace)}})
                gid = self.api('goals', {'brief':'solo edit'})['goal']['id']
                done = self.until(gid, 'completed')
                self.assertEqual(done['planning_turns'], expected_rounds)
                self.assertEqual(done['worktrees']['client']['branch'], 'feat/' + gid)
                self.assertEqual(Path(done['evidence']).read_text(), 'verified')
                self.assertFalse((repo/'solo-result').exists())

    def test_planner_reuses_session_and_pauses_at_budget(self):
        self.kernel.config.runtime['max_planning_turns'] = 2
        gid = self.api('goals', {'brief':'planning loop'})['goal']['id']
        goal = self.until(gid, 'interrupted')
        self.assertEqual([j['status'] for j in goal['tasks']], ['failed', 'failed'])
        self.assertEqual(goal['planning_turns'], 2)
        planners = [s for s in self.kernel.store.list_sessions(seat_id='chief') if s.channel_id == gid]
        self.assertEqual(len(planners), 1)
        self.assertEqual(planners[0].turn_count, 2)
        self.api(f'goals/{gid}/resume', {})
        self.assertEqual(self.until(gid, 'completed')['result'], 'reviewed')

    def test_legacy_reports_are_archived_and_history_is_paged(self):
        for i in range(36):
            task = dict(id='old-job', result='legacy report' * 2000, status='done') if i == 35 else None
            self.kernel.store.save_goal(dict(id=f'old-{i}', status='completed', brief='historic',
                                            tasks=[task] if task else [], decisions=[], notes=[]))
        stamp = self.kernel.store.get_goal('old-35')['updated_at']
        self.kernel.stop()
        with sqlite3.connect(self.root/'data'/'fulcrum.db') as db:
            db.execute('PRAGMA user_version=0')
        self.start()
        page = self.api('goals')
        self.assertTrue(page['has_more'])
        self.assertEqual(len(page['goals']), 30)
        self.assertEqual(len(self.api('goals?offset=30')['goals']), 6)
        self.assertEqual(page['goals'][0]['updated_at'], stamp)
        self.assertIn('truncated', page['goals'][0]['tasks'][0]['result'])
        self.assertEqual(self.api('goals/old-35?report=old-job')['report'], 'legacy report' * 2000)
        self.assertLess(len(json.dumps(self.kernel.store.get_goal('old-35'))), 5000)

    def test_solo_rejection_and_invalid_output(self):
        self.api('settings', {'worker_count':0})
        gid = self.api('goals', {'brief':'Make a release decision'})['goal']['id']
        did = self.until(gid, 'waiting')['decisions'][0]['id']
        self.api(f'decisions/{did}/resolve', {'resolution':'Do not release','status':'rejected'})
        self.assertEqual(self.until(gid, 'rejected')['result'], 'Do not release')
        with self.assertRaises(urllib.error.HTTPError):
            self.api(f'goals/{gid}/resume', {})
        failed = self.api('goals', {'brief':'bad response'})['goal']['id']
        self.assertIn('Invalid assistant action', self.until(failed, 'failed')['result'])

    def test_interruption_resume_and_settings_round_trip(self):
        text = 'Custom role for {seat_name} with literal ${PATH}'
        self.api('settings', {'chief':{'system_prompt':text}, 'worker_count':0})
        self.assertEqual(load_config(self.cfg_path).chief.system_prompt, text)
        gid = self.api('goals', {'brief':'interrupt before deciding'})['goal']['id']
        self.until(gid, 'running')
        self.kernel.stop()
        self.start()
        self.until(gid, 'interrupted')
        self.api(f'goals/{gid}/resume', {})
        self.until(gid, 'waiting')
        with self.assertRaises(urllib.error.HTTPError):
            self.api(f'goals/{gid}/resume', {})

    def test_pause_and_distinct_owner_requests(self):
        self.api('settings', {'worker_count': 0})
        first = self.api('goals', {'brief': 'interrupt before authorization'})['goal']['id']
        self.until(first, 'running')
        self.api(f'goals/{first}/pause', {})
        self.until(first, 'interrupted')
        second = self.api('goals', {'brief': 'choose target'})['goal']['id']
        second_request = self.until(second, 'waiting')['decisions'][-1]
        self.assertEqual(second_request['kind'], 'decision')
        self.api(f'goals/{first}/resume', {})
        self.until(first, 'waiting')
        resolution_path = 'decisions/' + second_request['id'] + '/resolve'
        with self.assertRaises(urllib.error.HTTPError):
            self.api(resolution_path, {'resolution': 'Mobile', 'status': 'unknown'})
        self.api(resolution_path, {'resolution': 'Mobile'})
        self.assertIn('Mobile', self.until(second, 'completed')['result'])
        self.until(first, 'waiting')

    def test_second_kernel_cannot_claim_active_work(self):
        self.api('settings', {'worker_count': 0})
        gid = self.api('goals', {'brief': 'interrupt this running step'})['goal']['id']
        self.until(gid, 'running')
        second = FulcrumKernel(load_config(self.cfg_path))
        try:
            with self.assertRaisesRegex(RuntimeError, 'Another kernel'):
                second.start()
            self.until(gid, 'running')
        finally:
            second.stop()

    def test_routine_work_delivers_without_owner_request(self):
        workers = self.api('preflight')['settings']['workers']
        workers[0]['workspace'] = str(self.worker_dir / 'client')
        self.api('settings', {'workers': workers})
        gid = self.api('goals', {'brief': 'Review both components, internal only'})['goal']['id']
        goal = self.until(gid, 'completed')
        self.assertIn('Verified client tests', goal['tasks'][0]['result'])
        self.assertEqual(goal['decisions'], [])
        self.assertEqual(self.api('decisions?status=pending')['decisions'], [])
        self.assertIn('Verified server tests', goal['evidence'])

    def test_paused_work_order_keeps_branch_and_directory(self):
        gid = self.api('goals', {'brief': 'pause worker during verification'})['goal']['id']
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            goal = self.kernel.store.get_goal(gid)
            if goal['tasks'] and goal['tasks'][0].get('worktrees'):
                break
            time.sleep(.03)
        request = urllib.request.Request(self.url + '/api/worktrees/' + goal['tasks'][0]['id'],
                                         method='DELETE', headers={'Authorization': 'Bearer fixture-owner'})
        with self.assertRaises(urllib.error.HTTPError) as active:
            urllib.request.urlopen(request, timeout=5)
        self.assertEqual(active.exception.code, 409)
        stopped = self.api(f'goals/{gid}/pause', {})['goal']
        task = stopped['tasks'][0]
        self.assertEqual(task['status'], 'interrupted')
        self.assertEqual(task['worktrees']['client']['worktree_path'], task['workspace'])
        self.assertTrue(Path(task['workspace'], 'evidence.txt').is_file())
        self.assertTrue(task['worktrees']['client']['branch'])

    def test_action_is_unique_and_outermost(self):
        gid = self.api('goals', {'brief':'nested example'})['goal']['id']
        self.assertEqual(self.until(gid, 'waiting')['decisions'][0]['kind'], 'authorization')
        action = '{"action":"complete","result":"example","evidence":"example"}'
        self.assertEqual(extract_action_object('[Analysis] ready\n' + action)['action'], 'complete')
        for prefix in ("[See report](report.md) · - [ ] · [Task 1]", "日志 {status: 500} 数据 [1, 2]",
                       '{"example":{"note":"curly } and quote"}}'):
            self.assertEqual(extract_action_object(prefix + "\n" + action)["action"], "complete")
        for invalid in (action + '\n' + action, 'Draft [{"sample":' + action + '}]',
                        'Incomplete {"draft":' + action, '[' + action + ']'):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                extract_action_object(invalid)

    def test_pause_between_reservation_and_runtime_registration(self):
        entered, release, returned = threading.Event(), threading.Event(), threading.Event()
        original = self.kernel.start_reserved_goal_turn

        def delayed(*args):
            entered.set()
            self.assertTrue(release.wait(5))
            try:
                return original(*args)
            finally:
                returned.set()

        with mock.patch.object(self.kernel, 'start_reserved_goal_turn', delayed), \
             mock.patch.object(self.kernel.runtime, 'submit', wraps=self.kernel.runtime.submit) as submit:
            gid = self.api('goals', {'brief':'pause before launch'})['goal']['id']
            try:
                self.assertTrue(entered.wait(5))
                self.api(f'goals/{gid}/pause', {})
            finally:
                release.set()
            self.assertTrue(returned.wait(5))
            submit.assert_not_called()
            self.assertTrue(self.kernel.seat_available(self.kernel.config.chief.id))
            self.assertEqual(self.kernel.store.get_goal(gid)['status'], 'interrupted')

    def test_parallel_edits_reach_next_batch_and_active_tree_resists_force_clean(self):
        gid = self.api('goals', {'brief':'parallel integration'})['goal']['id']
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline and not (self.root/'verifying').exists():
            time.sleep(.02)
        try:
            goal = self.kernel.store.get_goal(gid)
            self.assertTrue((self.root/'verifying').exists(), goal)
            seed, primary, sibling, verifying = goal['tasks']
            item = next(w for w in self.api('worktrees')['worktrees'] if w['task_id'] == seed['id'])
            self.assertEqual((item['active_task_id'], item['seat_id']), (verifying['id'], 'B'))
            self.assertEqual(sibling['integration'], 'integrated')
            self.assertEqual(primary['workspace'], verifying['workspace'])
            request = urllib.request.Request(self.url + '/api/worktrees/' + seed['id'] + '?force=1',
                                             method='DELETE', headers={'Authorization':'Bearer fixture-owner'})
            with self.assertRaises(urllib.error.HTTPError) as active:
                urllib.request.urlopen(request, timeout=5)
            self.assertEqual(active.exception.code, 409)
            # The configured port is zero, so CLI must consult the kernel owner lock on fallback.
            from fulcrum import cli
            with mock.patch.object(cli, '_api_request', return_value=None):
                self.assertEqual(cli.cmd_worktree_clean(
                    mock.Mock(config=self.cfg_path, task_id=seed['id'], force=True)), 1)
            self.assertTrue(Path(item['worktree_path'], 'sibling').is_file())
            self.assertEqual(subprocess.check_output(['git','-C',item['worktree_path'],'diff','--cached']), b'')
            self.assertFalse((self.worker_dir/'client'/'primary').exists())
        finally:
            (self.root/'finish').touch()
        self.assertEqual(self.until(gid, 'completed')['result'], 'verified both artifacts')

    def test_conflicting_workers_require_verified_integration(self):
        (self.root/'finish').touch()
        gid = self.api('goals', {'brief':'parallel integration conflict case'})['goal']['id']
        goal = self.until(gid, 'completed')
        seed, primary, sibling, repair, verification = goal['tasks']
        self.assertEqual(repair['integrates'], sibling['id'])
        self.assertIn('verified combined evidence', repair['result'])
        self.assertEqual(Path(primary['workspace'], 'evidence.txt').read_text(), 'primary + sibling')
        self.assertEqual(Path(sibling['workspace'], 'evidence.txt').read_text(), 'sibling')
        self.assertEqual(verification['workspace'], seed['workspace'])

    def test_pause_during_claude_gateway_retry(self):
        self.api('settings', {'chief': {'runtime_provider': 'claude-code'}, 'worker_count': 0})
        entered, release, finished = threading.Event(), threading.Event(), threading.Event()
        claude = self.kernel.runtime.claude
        retry = claude._restart_handle
        def delayed(*args, **kwargs):
            entered.set()
            try:
                self.assertTrue(release.wait(5))
                return retry(*args, **kwargs)
            finally:
                finished.set()
        with mock.patch.object(claude, '_restart_handle', delayed), \
             mock.patch.object(self.kernel.gateway, 'record_failure', return_value=('test', None, True)):
            gid = self.api('goals', {'brief':'retry after quota'})['goal']['id']
            try:
                self.assertTrue(entered.wait(5))
                self.api(f'goals/{gid}/pause', {})
            finally:
                release.set()
            self.assertTrue(finished.wait(5))
            self.assertEqual((self.root/'data'/'attempts').read_text().splitlines(), ['attempt'])
            self.assertTrue(self.kernel.seat_available(self.kernel.config.chief.id))

    def test_fresh_claude_turn_reports_oversized_context(self):
        self.api('settings', {'chief': {'runtime_provider': 'claude-code'}, 'worker_count': 0})
        gid = self.api('goals', {'brief': 'oversized goal'})['goal']['id']
        self.assertIn('prompt is too long', self.until(gid, 'failed')['result'])

    def test_multi_step_repo_continuity_prose_json_and_artifact_compaction(self):
        gid = self.api('goals', {'brief': 'multi-step repo continuity'})['goal']['id']
        goal = self.until(gid, 'completed')
        self.assertEqual(len(goal['tasks']), 2)
        wt1 = goal['tasks'][0]['worktrees']['client']['worktree_path']
        wt2 = goal['tasks'][1]['worktrees']['client']['worktree_path']
        br1 = goal['tasks'][0]['worktrees']['client']['branch']
        br2 = goal['tasks'][1]['worktrees']['client']['branch']
        # Sequential batches on the same repo share the exact goal worktree & feature branch
        self.assertEqual(wt1, wt2)
        self.assertEqual(br1, br2)
        self.assertEqual(br1, f'feat/{gid}')
        # Worker B (whose own workspace is server_dir!) still resolved client & saw Worker A's uncommitted patch
        self.assertIn('Step2 saw: patched-v2', goal['result'])
        # Full report preserved in task record AND archived to 0600 report.md on disk
        self.assertTrue(goal['tasks'][0]['result_truncated'])
        self.assertLess(len(goal['tasks'][0]['result']), 5000)
        self.assertGreater(len(self.api(f"goals/{gid}?report={goal['tasks'][0]['id']}")['report']), 5000)
        report_file = Path(goal['evidence'])
        self.assertTrue(report_file.is_file())
        self.assertEqual(report_file.stat().st_mode & 0o777, 0o600)

    def test_parallel_same_repo_tasks_isolate_worktrees_cleanly(self):
        gid = self.api('goals', {'brief': 'parallel same repo'})['goal']['id']
        goal = self.until(gid, 'completed')
        wt1 = goal['tasks'][0]['worktrees']['client']['worktree_path']
        wt2 = goal['tasks'][1]['worktrees']['client']['worktree_path']
        br1 = goal['tasks'][0]['worktrees']['client']['branch']
        br2 = goal['tasks'][1]['worktrees']['client']['branch']
        self.assertNotEqual(wt1, wt2)
        self.assertNotEqual(br1, br2)
        self.assertTrue(Path(wt1).is_dir() and Path(wt2).is_dir())
        # Verify extract_action_object handles embedded triple-backticks inside JSON strings + trailing prose
        tricky = (
            "Analysis done.\n```json\n"
            + json.dumps({
                "action": "dispatch",
                "tasks": [{"worker": "A", "title": "Patch", "prompt": "Fix:\n```python\nx = 1\n```\nnow"}],
            })
            + "\n```\nAwaiting worker execution."
        )
        parsed = extract_action_object(tricky)
        self.assertEqual(parsed["action"], "dispatch")
        self.assertIn("```python", parsed["tasks"][0]["prompt"])
