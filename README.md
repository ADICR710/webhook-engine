# Distributed Background Job Queue & Webhook Delivery Engine

A fault-tolerant background job queue and signed webhook delivery system built with **Node.js**, **Express**, **PostgreSQL 16**, **Redis 7**, and **React + Vite**. Designed around the **Transactional Outbox Pattern**, idempotent ingestion, HMAC-SHA256 webhook signing, exponential backoff retries, dead-letter routing, chaos simulation, and live operational monitoring.

## Monorepo Structure

* api/ - Express ingestion and management API (POST /jobs, GET /jobs, GET /jobs/:id, POST /jobs/:id/retry), schema.sql, and background outbox relay.
* worker/ - Stateless worker process claiming jobs, signing payloads with HMAC-SHA256, recording delivery attempts, scheduling backoff retries, and moving exhausted jobs to dead_letter.
* simulator/ - Local webhook receiver (:4001) supporting signature verification and runtime chaos modes (normal, fail_500, slow).
* dashboard/ - React + Vite monitoring UI (:5173) for job filtering, attempt log inspection, manual job replay, job enqueueing, and simulator mode switching.

## Running Locally

1. Start PostgreSQL 16 and Redis 7 (via Docker Desktop) and ensure .env is configured at the root.
2. Start API: npm --prefix .\api run dev
3. Start Worker: npm --prefix .\worker run dev
4. Start Simulator: npm --prefix .\simulator run dev
5. Start Dashboard: npm --prefix .\dashboard run dev
