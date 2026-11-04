"""Demo orchestration contracts with fake Docker/CLI commands; not container evidence."""
import csv
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
SUPPORT = ROOT / 'scripts/lib/demo-support.py'

# The fake services exercise script parsing, polling and cleanup without a daemon.
FAKE = r'''#!/usr/bin/env python3
import json, os, sys
from pathlib import Path
p = Path(os.environ['FAKE_STATE'])
s = json.loads(p.read_text())
a = sys.argv[1:]
def save(): p.write_text(json.dumps(s))
if Path(sys.argv[0]).name == 'java':
    a = a[2:]
    command = a[0]
    if command == 'status' and a[1] == 'nam06-readiness-probe':
        leader = 'node-3' if s.get('leader_dead') else 'node-2'
        configured = os.environ['SCHEDULER_ADDRESSES']
        print('error=' + ('NOT_FOUND' if configured.startswith(leader + '@') else 'DEADLINE_EXCEEDED'), file=sys.stderr)
        sys.exit(4)
    if command == 'submit':
        s['payload'] = ' '.join(a[2:]); save()
        print('task_id=demo-task status=PENDING leader_id=node-2')
    else:
        state, attempt, worker = 'RUNNING', 1, 'worker-1'
        if s.get('worker_dead'):
            attempt, worker = 2, 'worker-2'
            s['replacement_queries'] = s.get('replacement_queries', 0) + 1
            if s['replacement_queries'] > 1: state = 'COMPLETED'
        elif s.get('leader_dead') or s.get('payload') == 'FIBONACCI 10':
            state = 'COMPLETED'
        if os.environ.get('FAKE_STALL'): state = 'RUNNING'
        save()
        result = '55' if s.get('payload') == 'FIBONACCI 10' else 'Slept+15000+ms'
        print(f'task_id=demo-task status={state} attempt={attempt} worker={worker} result={result}')
    sys.exit(0)
if a[0] == 'info':
    sys.exit(1 if os.environ.get('FAKE_NO_DAEMON') else 0)
if a[0] == 'inspect': print('12345'); sys.exit(0)
a = a[1:]
if 'config' in a:
    services = {}
    for kind in ['scheduler', 'worker']:
        for i in [1, 2, 3]:
            services[f'{kind}-{i}'] = {'container_name': f'{kind}-{i}', 'ports': [{'target': 50051, 'published': '50051'}]}
    print(json.dumps({'name': 'original', 'services': services, 'networks': {'default': {'name': 'original_default'}}}))
    sys.exit(0)
project = a[a.index('-p') + 1]
config = Path(a[a.index('-f') + 1])
s['compose'] = json.loads(config.read_text())
s['project'] = project
a = a[a.index('-f') + 2:]
command = a[0]
s.setdefault('commands', []).append(a); save()
if command == 'up': s['up'] = True; save()
elif command == 'down': s['down'] = True; save()
elif command == 'port': print('127.0.0.1:5100' + a[1][-1])
elif command == 'ps':
    if '--services' in a:
        print('\n'.join(s['compose']['services']))
    elif '-q' in a: print('container-' + a[-1])
    elif '-aq' in a and os.environ.get('FAKE_EXISTING'): print('pre-existing-container')
    elif '-aq' not in a: print('six mock containers')
elif command == 'kill':
    s['worker_dead' if a[-1].startswith('worker') else 'leader_dead'] = True
    save()
elif command == 'logs':
    print('WORKER_REGISTERED leaderId=node-2')
    print('RUNNING taskId=demo-task attempt=1')
    if s.get('leader_dead'): print('WORKER_REGISTERED leaderId=node-3')
    if s.get('worker_dead'): print('TASK_REQUEUED reason=WORKER_UNAVAILABLE taskId=demo-task')
'''


class DemoScriptsTest(unittest.TestCase):
    def run_demo(self, name, **extra):
        with tempfile.TemporaryDirectory() as directory:
            directory = Path(directory)
            state = directory / 'state.json'
            state.write_text('{}')
            for command in ('docker', 'java'):
                executable = directory / command
                executable.write_text(FAKE)
                executable.chmod(0o755)
            jar = directory / 'client.jar'
            jar.touch()
            results = directory / 'metrics.csv'
            env = {**os.environ, 'PATH': str(directory) + os.pathsep + os.environ['PATH'],
                   'FAKE_STATE': str(state), 'DEMO_JAVA': str(directory / 'java'),
                   'DEMO_CLIENT_JAR': str(jar), 'DEMO_RESULTS': str(results),
                   'DEMO_RUN_ID': 'test', 'DEMO_PROJECT': 'nam06-demo-test',
                   'DEMO_TASK_SLEEP_MS': '15000', 'DEMO_TIMEOUT_SECONDS': '1',
                   'DEMO_COMMAND_TIMEOUT_SECONDS': '5', **extra}
            run = subprocess.run(['bash', str(ROOT / 'scripts' / name)], cwd=directory,
                                 env=env, capture_output=True, text=True, timeout=30)
            recorded = list(csv.DictReader(results.read_text().splitlines())) if results.exists() else []
            return run, json.loads(state.read_text()), recorded

    def assert_cleanup(self, state):
        self.assertTrue(state['up'])
        self.assertTrue(state['down'])
        self.assertEqual(6, len(state['compose']['services']))
        for name, service in state['compose']['services'].items():
            self.assertEqual('nam06-demo-test-' + name, service['container_name'])
            self.assertNotIn('published', service['ports'][0])
            if name.startswith('scheduler'):
                self.assertEqual('true', service['environment']['SCHEDULER_DIAGNOSTICS'])
        self.assertEqual('nam06-demo-test_default', state['compose']['networks']['default']['name'])
        self.assertIn(['down', '--remove-orphans'], state['commands'])

    def test_normal_asserts_result_and_duplicate_and_owns_only_isolated_stack(self):
        run, state, rows = self.run_demo('demo-normal.sh')
        self.assertEqual(0, run.returncode, run.stdout + run.stderr)
        self.assertIn('ready_leader=node-2', run.stdout)
        self.assertIn('duplicate_task_id=demo-task', run.stdout)
        self.assertEqual([], rows)
        self.assert_cleanup(state)

    def test_worker_failure_requires_committed_requeue_and_attempt_two(self):
        run, state, rows = self.run_demo('demo-worker-failure.sh')
        self.assertEqual(0, run.returncode, run.stdout + run.stderr)
        self.assertIn('replacement_worker=worker-2 attempt=2', run.stdout)
        self.assertEqual({'worker_kill_to_requeue_ms', 'worker_kill_to_attempt2_running_ms',
                          'worker_kill_to_completion_ms'}, {row['metric'] for row in rows})
        self.assert_cleanup(state)

    def test_leader_failure_uses_actual_leader_and_preserves_worker_and_attempt(self):
        run, state, rows = self.run_demo('demo-leader-failure.sh')
        self.assertEqual(0, run.returncode, run.stdout + run.stderr)
        self.assertIn(['kill', '-s', 'SIGKILL', 'scheduler-2'], state['commands'])
        self.assertIn('old_leader=node-2 new_leader=node-3', run.stdout)
        self.assertIn('attempt_before=1 attempt_after=1', run.stdout)
        self.assertEqual(3, len(rows))
        self.assert_cleanup(state)

    def test_poll_timeout_is_explicit_and_still_cleans_up(self):
        run, state, _ = self.run_demo('demo-normal.sh', FAKE_STALL='1')
        self.assertNotEqual(0, run.returncode)
        self.assertIn('Timed out: task demo-task reaches COMPLETED', run.stderr)
        self.assert_cleanup(state)

    def test_unavailable_daemon_creates_no_stack(self):
        run, state, _ = self.run_demo('demo-normal.sh', FAKE_NO_DAEMON='1')
        self.assertNotEqual(0, run.returncode)
        self.assertIn('Docker daemon unavailable', run.stderr)
        self.assertNotIn('up', state)
        self.assertNotIn('down', state)

    def test_existing_project_is_refused_without_starting_or_removing_it(self):
        run, state, _ = self.run_demo('demo-normal.sh', FAKE_EXISTING='1')
        self.assertNotEqual(0, run.returncode)
        self.assertIn('already has containers; refusing', run.stderr)
        self.assertNotIn('up', state)
        self.assertNotIn('down', state)


class DemoSupportTest(unittest.TestCase):
    def helper(self, *args, text=None):
        return subprocess.run([sys.executable, str(SUPPORT), *map(str, args)],
                              input=text, capture_output=True, text=True, check=True).stdout

    def test_decodes_cli_fields_and_computes_csv_summary(self):
        self.assertEqual('Slept 15 ms\n', self.helper('field', 'result', text='result=Slept+15+ms'))
        before = int(self.helper('clock'))
        self.assertGreaterEqual(int(self.helper('clock')), before)
        with tempfile.TemporaryDirectory() as directory:
            file = Path(directory) / 'metrics.csv'
            for value in (8, 2, 5):
                self.helper('append', file, 'leader-failure', 'test', 'metric', value, 'n1', 'n2', 'worker,1', 1)
            summary = list(csv.DictReader(self.helper('summarize', file).splitlines()))[0]
            self.assertEqual(('3', '2', '5', '8'), tuple(summary[k] for k in ('observations', 'min_ms', 'median_ms', 'max_ms')))
            self.assertEqual(4, len(file.read_text().splitlines()))


if __name__ == '__main__':
    unittest.main()
