"""A worker: takes jobs from the queue and processes them, forever."""
import os
import signal
import socket
import time

import redis

from app import jobqueue as q

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
FAIL_RATE = float(os.getenv("FAIL_RATE", "0.25"))  # pretend 25% of sends fail at first


def main() -> None:
    r = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    worker_id = os.getenv("WORKER_ID") or socket.gethostname()
    print(f"[{worker_id}] started (fail rate {FAIL_RATE:.0%})", flush=True)

    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)   # finish the current job, then exit cleanly
    signal.signal(signal.SIGINT, stop)

    last_housekeeping = 0.0
    while running:
        q.heartbeat(r, worker_id)

        if time.time() - last_housekeeping > 1:
            q.release_due_retries(r)
            recovered = q.recover_from_dead_workers(r)
            if recovered:
                print(f"[{worker_id}] recovered {recovered} job(s) from a dead worker", flush=True)
            last_housekeeping = time.time()

        job_id = q.claim(r, worker_id, timeout=1)
        if not job_id:
            continue

        job = q.get_job(r, job_id)
        try:
            sent = q.send_email(r, job_id, job["payload"], FAIL_RATE)
            q.complete(r, worker_id, job_id)
            print(f"[{worker_id}] {job_id} done{'' if sent else ' (already sent, skipped duplicate)'}", flush=True)
        except q.TemporaryFailure as err:
            outcome = q.fail(r, worker_id, job_id, str(err))
            print(f"[{worker_id}] {job_id} failed -> {outcome}", flush=True)

    print(f"[{worker_id}] stopped", flush=True)


if __name__ == "__main__":
    main()
