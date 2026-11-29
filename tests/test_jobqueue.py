import fakeredis
import pytest
from fastapi.testclient import TestClient

from app import jobqueue as q
from app.api import app, get_redis


@pytest.fixture
def r():
    return fakeredis.FakeRedis(decode_responses=True)


@pytest.fixture
def client(r):
    app.dependency_overrides[get_redis] = lambda: r
    yield TestClient(app)
    app.dependency_overrides.clear()


def test_enqueue_puts_job_on_ready_queue(r):
    job_id, created = q.enqueue(r, {"to": "a@x.com"})
    assert created
    assert r.lrange(q.READY, 0, -1) == [job_id]
    assert q.get_job(r, job_id)["status"] == "queued"


def test_same_idempotency_key_returns_the_same_job(r):
    first, _ = q.enqueue(r, {"to": "a@x.com"}, idempotency_key="rsvp-42")
    second, created = q.enqueue(r, {"to": "a@x.com"}, idempotency_key="rsvp-42")
    assert second == first and created is False
    assert r.llen(q.READY) == 1


def test_claim_moves_job_to_the_workers_processing_list(r):
    job_id, _ = q.enqueue(r, {})
    assert q.claim(r, "w1", timeout=0.1) == job_id
    assert r.llen(q.READY) == 0
    assert r.lrange(q.processing_key("w1"), 0, -1) == [job_id]
    assert q.get_job(r, job_id)["status"] == "processing"


def test_complete_marks_done(r):
    job_id, _ = q.enqueue(r, {})
    q.claim(r, "w1", timeout=0.1)
    q.complete(r, "w1", job_id)
    assert q.get_job(r, job_id)["status"] == "done"
    assert r.llen(q.processing_key("w1")) == 0


def test_failure_schedules_a_retry_with_backoff(r):
    job_id, _ = q.enqueue(r, {})
    q.claim(r, "w1", timeout=0.1)
    assert q.fail(r, "w1", job_id, "boom") == "retrying"
    assert r.zcard(q.DELAYED) == 1
    retry_at = r.zscore(q.DELAYED, job_id)
    assert retry_at >= q.now() + q.BASE_DELAY * 0.9


def test_backoff_doubles_each_attempt(r, monkeypatch):
    monkeypatch.setattr(q.random, "uniform", lambda a, b: 0)   # no jitter
    job_id, _ = q.enqueue(r, {})
    delays = []
    for _ in range(3):
        r.lpush(q.processing_key("w1"), job_id)
        before = q.now()
        q.fail(r, "w1", job_id, "boom")
        delays.append(round(r.zscore(q.DELAYED, job_id) - before))
        r.zrem(q.DELAYED, job_id)
    assert delays == [1, 2, 4]


def test_job_goes_to_dead_letter_queue_after_max_attempts(r):
    job_id, _ = q.enqueue(r, {})
    for _ in range(q.MAX_ATTEMPTS):
        r.lpush(q.processing_key("w1"), job_id)
        outcome = q.fail(r, "w1", job_id, "boom")
    assert outcome == "dead"
    assert r.lrange(q.DEAD, 0, -1) == [job_id]
    assert q.get_job(r, job_id)["status"] == "dead"


def test_due_retries_go_back_to_ready_queue(r):
    job_id, _ = q.enqueue(r, {})
    r.lpop(q.READY)
    r.zadd(q.DELAYED, {job_id: q.now() - 1})
    assert q.release_due_retries(r) == 1
    assert r.lrange(q.READY, 0, -1) == [job_id]


def test_retries_not_yet_due_stay_waiting(r):
    job_id, _ = q.enqueue(r, {})
    r.lpop(q.READY)
    r.zadd(q.DELAYED, {job_id: q.now() + 60})
    assert q.release_due_retries(r) == 0


def test_jobs_of_a_crashed_worker_are_recovered(r):
    job_id, _ = q.enqueue(r, {})
    q.heartbeat(r, "w1")
    q.claim(r, "w1", timeout=0.1)
    r.delete("heartbeat:w1")                     # w1 stops sending heartbeats (crashed)
    assert q.recover_from_dead_workers(r) == 1
    assert r.lrange(q.READY, 0, -1) == [job_id]
    assert "crashed" in q.get_job(r, job_id)["error"]


def test_jobs_of_a_live_worker_are_left_alone(r):
    q.enqueue(r, {})
    q.heartbeat(r, "w1")
    q.claim(r, "w1", timeout=0.1)
    assert q.recover_from_dead_workers(r) == 0


def test_running_a_job_twice_sends_only_one_email(r, monkeypatch):
    monkeypatch.setattr(q.time, "sleep", lambda s: None)
    job_id, _ = q.enqueue(r, {"to": "a@x.com"})
    assert q.send_email(r, job_id, {"to": "a@x.com"}, fail_rate=0) is True
    assert q.send_email(r, job_id, {"to": "a@x.com"}, fail_rate=0) is False
    assert r.llen("emails:sent") == 1


def test_api_accepts_job_instantly(client):
    response = client.post("/jobs", json={"to": "a@x.com", "subject": "Hi"})
    assert response.status_code == 202
    job = client.get(f"/jobs/{response.json()['id']}").json()
    assert job["status"] == "queued"


def test_api_duplicate_request_returns_original_job(client):
    body = {"to": "a@x.com", "subject": "Hi", "idempotency_key": "order-7"}
    first = client.post("/jobs", json=body)
    second = client.post("/jobs", json=body)
    assert second.status_code == 200
    assert second.json() == {"id": first.json()["id"], "duplicate": True}


def test_api_rejects_bad_email(client):
    assert client.post("/jobs", json={"to": "nope", "subject": "Hi"}).status_code == 422


def test_api_unknown_job_is_404(client):
    assert client.get("/jobs/missing").status_code == 404


def test_api_stats_counts_queue(client):
    client.post("/jobs/demo?count=5")
    assert client.get("/stats").json()["queued"] == 5


def test_api_retry_dead_requeues_jobs(client, r):
    job_id, _ = q.enqueue(r, {})
    r.lpop(q.READY)
    r.lpush(q.DEAD, job_id)
    assert client.post("/dead/retry").json() == {"requeued": 1}
    assert r.lrange(q.READY, 0, -1) == [job_id]
