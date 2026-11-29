"""Postbox core: a reliable job queue on Redis.

Redis keys
  job:{id}            hash   - one job: status, attempts, payload, timestamps
  queue:ready         list   - jobs waiting for a worker
  queue:delayed       zset   - jobs waiting to be retried (score = when)
  queue:dead          list   - jobs that failed too many times
  processing:{worker} list   - jobs a worker is working on right now
  workers             set    - every worker that has ever started
  heartbeat:{worker}  string - exists only while that worker is alive (expires)
  idem:{key}          string - idempotency key -> job id (no duplicate jobs)
  sent:{job id}       string - the email for this job was already sent
  jobs:recent         list   - newest job ids, for the dashboard
"""
import json
import random
import time
import uuid
from typing import Optional

import redis

READY = "queue:ready"
DELAYED = "queue:delayed"
DEAD = "queue:dead"
WORKERS = "workers"
RECENT = "jobs:recent"

MAX_ATTEMPTS = 5
BASE_DELAY = 1.0          # seconds; retries wait 1, 2, 4, 8 ... seconds (+ jitter)
HEARTBEAT_TTL = 10        # a worker silent for this long is treated as dead


def processing_key(worker_id: str) -> str:
    return f"processing:{worker_id}"


def now() -> float:
    return time.time()


# ---------- Producing jobs ----------

def enqueue(r: redis.Redis, payload: dict, idempotency_key: Optional[str] = None) -> tuple:
    """Add a job. Returns (job_id, created). Same idempotency key -> same job, not a new one."""
    job_id = uuid.uuid4().hex[:12]
    if idempotency_key:
        # SET NX: only the first request with this key wins, even if two arrive at once.
        if not r.set(f"idem:{idempotency_key}", job_id, nx=True, ex=24 * 3600):
            return r.get(f"idem:{idempotency_key}"), False

    r.hset(f"job:{job_id}", mapping={
        "id": job_id,
        "status": "queued",
        "attempts": 0,
        "payload": json.dumps(payload),
        "created_at": now(),
        "updated_at": now(),
        "worker": "",
        "error": "",
    })
    r.lpush(RECENT, job_id)
    r.ltrim(RECENT, 0, 49)
    r.lpush(READY, job_id)
    return job_id, True


def get_job(r: redis.Redis, job_id: str) -> Optional[dict]:
    job = r.hgetall(f"job:{job_id}")
    if not job:
        return None
    job["attempts"] = int(job["attempts"])
    job["payload"] = json.loads(job["payload"])
    return job


def _update(r: redis.Redis, job_id: str, **fields) -> None:
    r.hset(f"job:{job_id}", mapping={**fields, "updated_at": now()})


# ---------- Consuming jobs ----------

def heartbeat(r: redis.Redis, worker_id: str) -> None:
    r.sadd(WORKERS, worker_id)
    r.set(f"heartbeat:{worker_id}", now(), ex=HEARTBEAT_TTL)


def claim(r: redis.Redis, worker_id: str, timeout: float = 1.0) -> Optional[str]:
    """Atomically move one job from the ready queue to this worker's processing list.
    If the worker crashes, the job is still in its processing list, so it is never lost."""
    job_id = r.blmove(READY, processing_key(worker_id), timeout, "RIGHT", "LEFT")
    if job_id:
        _update(r, job_id, status="processing", worker=worker_id)
    return job_id


def complete(r: redis.Redis, worker_id: str, job_id: str) -> None:
    _update(r, job_id, status="done", error="")
    r.lrem(processing_key(worker_id), 1, job_id)


def fail(r: redis.Redis, worker_id: str, job_id: str, error: str) -> str:
    """Record a failure. Retry later with exponential backoff, or give up into the dead-letter queue."""
    attempts = r.hincrby(f"job:{job_id}", "attempts", 1)
    if attempts >= MAX_ATTEMPTS:
        _update(r, job_id, status="dead", error=error)
        r.lpush(DEAD, job_id)
        outcome = "dead"
    else:
        delay = BASE_DELAY * (2 ** (attempts - 1)) + random.uniform(0, 0.5)
        _update(r, job_id, status="retrying", error=error, retry_at=now() + delay)
        r.zadd(DELAYED, {job_id: now() + delay})
        outcome = "retrying"
    r.lrem(processing_key(worker_id), 1, job_id)
    return outcome


# ---------- Housekeeping (any worker can run these safely) ----------

def release_due_retries(r: redis.Redis) -> int:
    """Move retries whose wait is over back to the ready queue."""
    moved = 0
    for job_id in r.zrangebyscore(DELAYED, 0, now(), start=0, num=100):
        # ZREM returns 1 for exactly one worker, so a job is never released twice.
        if r.zrem(DELAYED, job_id):
            _update(r, job_id, status="queued")
            r.lpush(READY, job_id)
            moved += 1
    return moved


def recover_from_dead_workers(r: redis.Redis) -> int:
    """Put back jobs that were being processed by a worker that stopped sending heartbeats."""
    recovered = 0
    for worker_id in r.smembers(WORKERS):
        if r.exists(f"heartbeat:{worker_id}"):
            continue
        while True:
            job_id = r.lmove(processing_key(worker_id), READY, "RIGHT", "LEFT")
            if job_id is None:
                break
            _update(r, job_id, status="queued", error=f"recovered from crashed worker {worker_id}")
            recovered += 1
        r.srem(WORKERS, worker_id)
    return recovered


# ---------- The actual work ----------

class TemporaryFailure(Exception):
    """The email provider had a problem; worth retrying."""


def send_email(r: redis.Redis, job_id: str, payload: dict, fail_rate: float) -> bool:
    """Pretend to send an email through a provider. Returns False if it was already sent.

    The job id is used as an idempotency key with the (simulated) provider, the way real
    email and payment APIs accept one. If this job runs twice, for example because a
    worker crashed after sending but before marking the job done, only one email goes out.
    """
    if r.exists(f"sent:{job_id}"):
        return False                                 # already sent: skip the slow part
    time.sleep(random.uniform(0.5, 2.0))             # email providers are slow
    if random.random() < fail_rate:
        raise TemporaryFailure("email provider timed out")
    # The provider's own duplicate check: SET NX succeeds for exactly one sender.
    if not r.set(f"sent:{job_id}", now(), nx=True, ex=7 * 24 * 3600):
        return False
    r.lpush("emails:sent", json.dumps({"job": job_id, "to": payload.get("to")}))
    return True


# ---------- Dashboard numbers ----------

def stats(r: redis.Redis) -> dict:
    workers = []
    for worker_id in sorted(r.smembers(WORKERS)):
        workers.append({
            "id": worker_id,
            "alive": bool(r.exists(f"heartbeat:{worker_id}")),
            "busy_with": r.lrange(processing_key(worker_id), 0, -1),
        })
    recent = [get_job(r, j) for j in r.lrange(RECENT, 0, 11)]
    return {
        "queued": r.llen(READY),
        "retrying": r.zcard(DELAYED),
        "processing": sum(len(w["busy_with"]) for w in workers),
        "dead": r.llen(DEAD),
        "emails_sent": r.llen("emails:sent"),
        "workers": workers,
        "recent": [j for j in recent if j],
    }
