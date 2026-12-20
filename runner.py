import http.client
import json
import os
import re
import ssl
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

MODES = ('1', '4', '8', '16', '32', 'sustained', 'duplex', 'python')
STREAMS = 4
CASES = (('down', 32_000_000), ('up', 8_000_000))


def emit(**data):
    print(json.dumps(data, separators=(',', ':')), flush=True)


def utc():
    return datetime.now(timezone.utc).isoformat()


def transfer(host, key, context, op, size, payload):
    headers = {'X-Bench-Key': key, 'Accept-Encoding': 'identity'}
    conn = http.client.HTTPSConnection(host, timeout=15, context=context)
    try:
        if op == 'down':
            conn.request('GET', f'/down?n={size}', headers=headers)
        else:
            headers['Content-Length'] = str(size)
            conn.request('POST', f'/up?n={size}', payload, headers)
        with conn.getresponse() as response:
            if response.status != (200 if op == 'down' else 204):
                return f'HTTP {response.status}'
            if op == 'down':
                count = 0
                while count <= size:
                    chunk = response.read(min(256 * 1024, size + 1 - count))
                    if not chunk:
                        break
                    count += len(chunk)
                if count != size:
                    return 'Incorrect download size'
    finally:
        conn.close()
    return None


def python_child():
    host = os.getenv('BENCH_HOST', '')
    key = os.getenv('BENCH_KEY', '')
    if not re.fullmatch(r'[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.onrender\.com',
                        host, re.ASCII | re.IGNORECASE) or not re.fullmatch(r'[ -~]+', key):
        emit(mode='python', lang='python', error='Invalid BENCH_HOST or BENCH_KEY')
        return 2

    context = ssl.create_default_context()
    context.set_alpn_protocols(['http/1.1'])
    payload = bytes(8_000_000 // STREAMS)
    with ThreadPoolExecutor(max_workers=STREAMS) as pool:
        for number in range(1, 4):
            for op, total in CASES:
                size = total // STREAMS
                start = time.perf_counter()
                jobs = [pool.submit(transfer, host, key, context, op, size, payload)
                        for _ in range(STREAMS)]
                completed = 0
                errors = {}
                for job in jobs:
                    try:
                        error = job.result()
                    except Exception as exc:
                        error = type(exc).__name__
                    if error:
                        errors.setdefault('error', error)
                    else:
                        completed += size
                seconds = time.perf_counter() - start
                down = completed if op == 'down' else 0
                up = completed if op == 'up' else 0
                emit(mode='python', lang='python', round=number, op=op,
                     seconds=seconds, down_bytes=down, up_bytes=up,
                     down_mbps=round(down * 8 / seconds / 1_000_000, 2),
                     up_mbps=round(up * 8 / seconds / 1_000_000, 2), **errors)
                if errors:
                    return 1
    return 0


def run(mode):
    import resource

    command = ([sys.executable, '-u', __file__, 'pychild'] if mode == 'python'
               else ['/app/client', mode])
    emit(event='start', mode=mode, utc=utc())
    before = resource.getrusage(resource.RUSAGE_CHILDREN)
    start = time.perf_counter()
    errors = {}
    try:
        code = subprocess.run(command, timeout=100).returncode
    except subprocess.TimeoutExpired:
        code = 124
        errors['error'] = 'Child timed out'
    except OSError as exc:
        code = 127
        errors['error'] = type(exc).__name__
    seconds = time.perf_counter() - start
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    cpu = (after.ru_utime - before.ru_utime) + (after.ru_stime - before.ru_stime)
    emit(event='end', mode=mode, utc=utc(), exit_code=code, seconds=seconds,
         cpu_pct=round(100 * cpu / seconds, 2), peak_rss_mib=round(after.ru_maxrss / 1024, 2),
         **errors)
    return code


if __name__ == '__main__':
    if len(sys.argv) == 2 and sys.argv[1] == 'pychild':
        sys.exit(python_child())
    if len(sys.argv) != 2 or sys.argv[1] not in MODES:
        emit(error='Expected one mode: ' + ', '.join(MODES))
        sys.exit(2)
    sys.exit(run(sys.argv[1]))
