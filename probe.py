import http.client
import json
import math
import os
import statistics
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

HOST = 'speed.cloudflare.com'
ROUNDS = 3
CASES = [('down', 1, 100_000_000), ('down', 4, 25_000_000),
         ('up', 1, 25_000_000), ('up', 4, 6_250_000)]
HEADERS = {'Accept-Encoding': 'identity', 'Cache-Control': 'no-cache',
           'Content-Type': 'application/octet-stream'}
ERRORS = (OSError, http.client.HTTPException, ValueError)


def emit(**data):
    print(json.dumps(data, separators=(',', ':')), flush=True)


def rate(size, seconds):
    return round(size * 8 / seconds / 1_000_000, 2)


def latency_stats(samples):
    changes = [abs(a - b) for a, b in zip(samples, samples[1:])]
    return {'median_ms': round(statistics.median(samples), 3),
            'p95_ms': round(sorted(samples)[math.ceil(.95 * len(samples)) - 1], 3),
            'jitter_ms': round(statistics.mean(changes), 3) if changes else None}


def request(conn, size, payload=None):
    if payload is None:
        conn.request('GET', f'/__down?bytes={size}&t={time.time_ns()}', headers=HEADERS)
    else:
        conn.request('POST', '/__up', payload, HEADERS)
    response = conn.getresponse()
    if not 200 <= response.status < 300:
        raise ValueError(f'HTTP {response.status}')
    count = 0
    while chunk := response.read(256 * 1024):
        count += len(chunk)
    if payload is None and count != size:
        raise ValueError(f'Expected {size} bytes, received {count}')
    return count if payload is None else len(payload)


def transfer(op, size, payload):
    conn = http.client.HTTPSConnection(HOST, timeout=15)
    try:
        return request(conn, size, payload if op == 'up' else None)
    finally:
        conn.close()


def batch(op, streams, size):
    payload = os.urandom(size) if op == 'up' else None
    with ThreadPoolExecutor(max_workers=streams) as pool:
        start = time.perf_counter()
        jobs = [pool.submit(transfer, op, size, payload) for _ in range(streams)]
        total = sum(job.result() for job in jobs)
        elapsed = time.perf_counter() - start
    if total != size * streams:
        raise ValueError('Incomplete transfer')
    return rate(total, elapsed)


def measure_latency():
    conn = http.client.HTTPSConnection(HOST, timeout=10)
    samples = []
    try:
        request(conn, 0)
        for _ in range(20):
            if conn.sock is None:
                conn.connect()
            start = time.perf_counter()
            request(conn, 0)
            samples.append(round(1000 * (time.perf_counter() - start), 3))
    finally:
        conn.close()
    emit(https_ms=samples, **latency_stats(samples))


def main():
    emit(utc=datetime.now(timezone.utc).isoformat(), target=HOST, rounds=ROUNDS)
    failures = 0
    try:
        measure_latency()
    except ERRORS as exc:
        failures += 1
        emit(stage='latency', error=str(exc))
    for op, streams, size in CASES:
        results = []
        name = f'{op}_{streams}'
        for i in range(ROUNDS):
            try:
                speed = batch(op, streams, size)
                results.append(speed)
                emit(case=name, run=i+1, bytes=size*streams, mbps=speed)
            except ERRORS as exc:
                failures += 1
                emit(case=name, run=i+1, error=str(exc))
        if results:
            emit(case=name, successes=len(results), median_mbps=statistics.median(results),
                 min_mbps=min(results), max_mbps=max(results))
    emit(failed_batches_or_latency=failures)
    return int(failures > 0)


if __name__ == '__main__':
    raise SystemExit(main())
