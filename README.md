# 📮 Postbox

[![CI](https://github.com/Megghaanaa/postbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Megghaanaa/postbox/actions/workflows/ci.yml)

> **A background job queue that doesn't lose your emails, and doesn't send them twice.**

Sending 200 "You're in!" emails inside a web request is how you get a slow website, a timeout, and a guest who receives the same email three times. 📬📬📬

Postbox does it properly: the API drops each email into a queue and replies instantly, and a team of workers sends them in the background. Failed sends are retried, hopeless ones are set aside, and if a worker crashes mid-email, another one quietly picks up where it left off.

![Postbox dashboard](docs/screenshot.png)

---

## ✨ What it does

- ⚡ **Instant API.** `POST /jobs` replies in milliseconds; the slow work happens later
- 👷 **Parallel workers.** Run 1, 3 or 10 workers; more workers, faster queue
- 🔁 **Retries with exponential backoff.** Wait 1 s, 2 s, 4 s, 8 s between tries, so a struggling provider isn't hammered
- 🪦 **Dead-letter queue.** After 5 failed tries, a job is parked for a human instead of retrying forever
- 🚑 **Crash recovery.** If a worker dies mid-job, the job goes back in the queue. Nothing is lost
- 🎯 **No duplicates.** Idempotency keys stop duplicate jobs *and* duplicate emails
- 📊 **Live dashboard.** Watch jobs move through the pipeline, every second

## 🗺️ How it works

```mermaid
flowchart LR
    U[🧑 Client] -->|POST /jobs| A[⚡ API]
    A -->|LPUSH| R[(📮 queue:ready)]
    R -->|BLMOVE| W1[👷 worker 1]
    R -->|BLMOVE| W2[👷 worker 2]
    R -->|BLMOVE| W3[👷 worker 3]
    W1 & W2 & W3 -->|success| S[✅ sent]
    W1 & W2 & W3 -->|failure| D[(⏳ queue:delayed)]
    D -->|when the wait is over| R
    W1 & W2 & W3 -->|5th failure| X[(🪦 queue:dead)]
```

**The life of a job:**

```
queued ──► processing ──► done ✅
              │
              ├──► retrying (wait 1s, 2s, 4s, 8s) ──► queued again
              │
              └──► dead 🪦 (after 5 failures)

worker crashes while processing? ──► queued again (picked up by another worker)
```

## 🧠 The distributed-systems ideas inside

| Problem | How Postbox handles it |
|---|---|
| A worker crashes holding a job | `BLMOVE` moves the job *atomically* from the queue into that worker's own `processing:{worker}` list. Each worker sends a heartbeat every second; if it goes silent for 10 s, any other worker moves its jobs back to the queue |
| Two workers grab the same job | Impossible: `BLMOVE` is atomic in Redis, so exactly one worker gets each job |
| Two workers release the same retry | `ZREM` returns 1 for exactly one caller, and only that caller re-queues the job |
| The email provider is down | Exponential backoff with jitter, then the dead-letter queue |
| The same request arrives twice | An idempotency key with `SET NX` returns the original job instead of creating a new one |
| A job runs twice (crash after sending, before marking done) | The job id is used as an idempotency key with the provider, so the second run sends nothing |

**Delivery guarantee:** jobs are delivered **at least once** (never lost, occasionally run twice), and idempotency makes the *effect* happen **exactly once** (one email). That's the standard pattern used with queues like SQS, RabbitMQ and Azure Service Bus.

## 🧱 Tech stack

```
┌──────────────────────────────┐
│  API        FastAPI          │
└─────────────┬────────────────┘
┌─────────────▼────────────────┐
│  Queue      Redis            │
└─────────────┬────────────────┘
┌─────────────▼────────────────┐
│  Workers    Python × N       │
└──────────────────────────────┘
   Infra   Docker Compose
   CI      GitHub Actions
```

## 🚀 Run it

```bash
docker compose up --build --scale worker=3
```

Open **http://localhost:8000** and press **Send 50 emails**. 🎉

### Try to break it

```bash
# Kill one worker in the middle of a job (no clean shutdown):
docker kill postbox-worker-2

# Watch the dashboard: within ~10 seconds its job is recovered by another worker.

# Scale up or down while it's running:
docker compose up -d --scale worker=6
```

## 🧪 Tests

```bash
pip install -r requirements.txt -r requirements-dev.txt
pytest -v
```

18 tests cover the queue logic (claiming, retries, backoff timing, dead letters, crash recovery, idempotency) and the API. They use `fakeredis`, an in-memory Redis, so they run in under a second with nothing else installed. GitHub Actions runs them on every push.

## 🔌 API

| Method | Endpoint | What it does |
|---|---|---|
| `POST` | `/jobs` | Queue one email (optional `idempotency_key`) |
| `POST` | `/jobs/demo?count=50` | Queue many test emails |
| `GET` | `/jobs/{id}` | A job's status, attempts and last error |
| `GET` | `/stats` | Queue sizes, workers, latest jobs |
| `POST` | `/dead/retry` | Give every dead-lettered job another chance |
| `GET` | `/health` | Checks the API can reach Redis 💓 |

## 🤔 Design decisions & trade-offs

**Why Redis lists instead of a "real" message broker?**
To show the mechanics. Brokers like RabbitMQ, SQS and Azure Service Bus do claiming, visibility timeouts and dead-lettering for you. Building them on Redis primitives makes each guarantee visible and testable.

**Why heartbeats instead of a timeout per job?**
A slow job and a dead worker look the same to a per-job timeout. A heartbeat checks the worker, not the job, so a slow email isn't mistaken for a crash.

**Why jitter on retries?**
If 50 jobs fail at the same moment, retrying all of them exactly 2 s later just causes another spike. A little randomness spreads them out.

**Known trade-off: Redis is a single point of failure.**
If Redis goes down, nothing moves, and without persistence enabled, queued jobs are lost on restart. In production: Redis with AOF persistence and a replica, or a managed broker (SQS, Azure Service Bus).

**Known trade-off: the "email" is simulated.**
Sending sleeps 0.5–2 s and fails 25% of the time (`FAIL_RATE`) on purpose, to exercise retries. Swapping in a real provider means changing one function.

## 🛣️ Roadmap

- [x] Queue, workers, retries with backoff, dead letters
- [x] Crash recovery with heartbeats
- [x] Idempotency keys (API and provider side)
- [x] Live dashboard
- [x] Tests + GitHub Actions CI
- [ ] 📈 Metrics (Prometheus): jobs per second, retry rate
- [ ] 🏷️ Job priorities
- [ ] 🔗 Connect [Meetup RSVP](https://github.com/Megghaanaa/meetup-rsvp) to send real RSVP confirmations

## 🙏 Notes

Built by [Meghana Peethambaran](https://github.com/Megghaanaa), with AI assistance for parts of the code. Every line was reviewed, run and understood before it went in. Inspired by my Azure Service Bus duplicate-message lab: same problem, built from scratch this time.

No emails were sent twice in the making of this project. 📮
