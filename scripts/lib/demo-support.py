#!/usr/bin/env python3
"""Standard-library helpers for bounded demo commands, CLI fields and CSV evidence."""
import csv
import json
from pathlib import Path
import statistics
import subprocess
import sys
import time
from urllib.parse import unquote_plus
import uuid

HEADER = ['scenario', 'run', 'metric', 'value_ms', 'old_leader', 'new_leader', 'worker', 'attempt']


def main():
    command, *args = sys.argv[1:]
    if command == 'clock':
        print(time.monotonic_ns() // 1_000_000)
    elif command == 'run-id':
        print(uuid.uuid4().hex[:12])
    elif command == 'field':
        fields = dict(token.split('=', 1) for token in sys.stdin.read().split() if '=' in token)
        if args[0] not in fields:
            raise ValueError('Missing CLI field: ' + args[0])
        print(unquote_plus(fields[args[0]]))
    elif command == 'run':
        try:
            result = subprocess.run(args[1:], timeout=float(args[0]))
            return result.returncode
        except subprocess.TimeoutExpired:
            print('Timed out running: ' + ' '.join(args[1:]), file=sys.stderr)
            return 124
    elif command == 'compose':
        project, destination = args
        config = json.load(sys.stdin)
        config.pop('name', None)
        for name, service in config['services'].items():
            service['container_name'] = project + '-' + name
            service['image'] = 'nam06-' + ('scheduler' if name.startswith('scheduler-') else 'worker') + '-demo:local'
            service['ports'] = [{'target': port['target'], 'host_ip': '127.0.0.1', 'protocol': 'tcp'}
                                for port in service.get('ports', [])]
            if name.startswith('scheduler-'):
                service.setdefault('environment', {})['SCHEDULER_DIAGNOSTICS'] = 'true'
        for name, network in config.get('networks', {}).items():
            if not network.get('external'):
                network['name'] = project + '_' + name
        Path(destination).write_text(json.dumps(config), encoding='utf-8')
    elif command == 'append':
        file, *row = args
        if len(row) != len(HEADER) or int(row[3]) < 0:
            raise ValueError('Expected CSV schema: ' + ','.join(HEADER))
        path = Path(file)
        path.parent.mkdir(parents=True, exist_ok=True)
        write_header = not path.exists() or path.stat().st_size == 0
        if not write_header:
            with path.open(newline='', encoding='utf-8') as source:
                if next(csv.reader(source), None) != HEADER:
                    raise ValueError('Existing CSV has incompatible header: ' + str(path))
        with path.open('a', newline='', encoding='utf-8') as output:
            writer = csv.writer(output)
            if write_header:
                writer.writerow(HEADER)
            writer.writerow(row)
    elif command == 'summarize':
        groups = {}
        with Path(args[0]).open(newline='', encoding='utf-8') as source:
            for row in csv.DictReader(source):
                groups.setdefault((row['scenario'], row['metric']), []).append(int(row['value_ms']))
        writer = csv.writer(sys.stdout)
        writer.writerow(['scenario', 'metric', 'observations', 'min_ms', 'median_ms', 'max_ms'])
        for (scenario, metric), values in sorted(groups.items()):
            writer.writerow([scenario, metric, len(values), min(values), statistics.median(values), max(values)])
    else:
        raise ValueError('Unknown helper command: ' + command)
    return 0


if __name__ == '__main__':
    try:
        sys.exit(main())
    except (ValueError, OSError, KeyError) as error:
        print('Demo helper error: ' + str(error), file=sys.stderr)
        sys.exit(2)
