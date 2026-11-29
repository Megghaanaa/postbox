"""Postbox API: accept jobs instantly, report on them, and serve the dashboard."""
import os
from pathlib import Path
from typing import Optional

import redis
from fastapi import Depends, FastAPI, HTTPException, Response
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

from app import jobqueue as q

app = FastAPI(title="Postbox")
STATIC = Path(__file__).parent / "static"


def get_redis() -> redis.Redis:
    return redis.Redis.from_url(os.getenv("REDIS_URL", "redis://localhost:6379/0"), decode_responses=True)


class EmailJob(BaseModel):
    to: str = Field(pattern=r"^[^@\s]+@[^@\s]+\.[^@\s]+$", max_length=254)
    subject: str = Field(min_length=1, max_length=200)
    idempotency_key: Optional[str] = Field(default=None, max_length=100)


@app.get("/", include_in_schema=False)
def dashboard():
    return FileResponse(STATIC / "index.html")


@app.get("/health")
def health(r: redis.Redis = Depends(get_redis)):
    r.ping()
    return {"status": "ok"}


@app.post("/jobs", status_code=202)
def create_job(job: EmailJob, response: Response, r: redis.Redis = Depends(get_redis)):
    job_id, created = q.enqueue(r, {"to": job.to, "subject": job.subject}, job.idempotency_key)
    if not created:
        response.status_code = 200   # same key seen before: return the original job
    return {"id": job_id, "duplicate": not created}


@app.post("/jobs/demo", status_code=202)
def create_demo_jobs(count: int = 20, r: redis.Redis = Depends(get_redis)):
    count = max(1, min(count, 500))
    ids = [q.enqueue(r, {"to": f"guest{i}@example.com", "subject": "You're in!"})[0] for i in range(count)]
    return {"created": len(ids)}


@app.get("/jobs/{job_id}")
def read_job(job_id: str, r: redis.Redis = Depends(get_redis)):
    job = q.get_job(r, job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="Job not found")
    return job


@app.get("/stats")
def read_stats(r: redis.Redis = Depends(get_redis)):
    return q.stats(r)


@app.post("/dead/retry")
def retry_dead(r: redis.Redis = Depends(get_redis)):
    """Give every dead-lettered job another chance (e.g. after fixing the email provider)."""
    moved = 0
    while (job_id := r.rpop(q.DEAD)) is not None:
        r.hset(f"job:{job_id}", mapping={"status": "queued", "attempts": 0, "error": ""})
        r.lpush(q.READY, job_id)
        moved += 1
    return {"requeued": moved}
