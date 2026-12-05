const path = require('path');
require('dotenv').config({ path: path.resolve(__dirname, '../../.env') });
const express = require('express');
const cors = require('cors');
const { v4: uuidv4 } = require('uuid');
const { pool } = require('./db');
const { redis } = require('./redis');
const { flushOutboxBatch, startOutboxRelay } = require('./outboxRelay');

const app = express();
app.use(cors());
app.use(express.json({ limit: '1mb' }));

// 1. Health check
app.get('/health', async (_req, res) => {
  try {
    await pool.query('SELECT 1');
    const pong = await redis.ping();
    res.json({ status: 'ok', postgres: 'connected', redis: pong });
  } catch (err) {
    res.status(503).json({ status: 'degraded', error: err.message });
  }
});

// 2. Idempotent Job Ingestion (Transactional Outbox)
app.post('/jobs', async (req, res) => {
  const idempotencyKey = req.header('Idempotency-Key') || req.body.idempotency_key || uuidv4();
  const {
    queue_name = 'default',
    target_url,
    payload = {},
    max_attempts = 5,
  } = req.body;

  if (!target_url || typeof target_url !== 'string') {
    return res.status(400).json({ error: 'target_url is required and must be a valid URL string' });
  }

  try {
    new URL(target_url);
  } catch {
    return res.status(400).json({ error: 'target_url must be a valid HTTP/HTTPS URL' });
  }

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    // Attempt atomic insert; on duplicate idempotency_key, do nothing
    const insertJobRes = await client.query(
      `INSERT INTO jobs (idempotency_key, queue_name, target_url, payload, max_attempts)
       VALUES ($1, $2, $3, $4::jsonb, $5)
       ON CONFLICT (idempotency_key) DO NOTHING
       RETURNING *`,
      [idempotencyKey, queue_name, target_url, JSON.stringify(payload), max_attempts]
    );

    if (insertJobRes.rows.length === 0) {
      // Duplicate request: return existing job without re-enqueuing
      const existingRes = await client.query(
        'SELECT * FROM jobs WHERE idempotency_key = $1',
        [idempotencyKey]
      );
      await client.query('COMMIT');
      return res.status(200).json({
        deduplicated: true,
        job: existingRes.rows[0],
      });
    }

    const job = insertJobRes.rows[0];

    // Write outbox event in the exact same transaction
    await client.query(
      `INSERT INTO outbox_events (job_id, queue_name)
       VALUES ($1, $2)`,
      [job.id, job.queue_name]
    );

    await client.query('COMMIT');

    // Eagerly flush outbox to Redis for sub-millisecond dispatch latency
    flushOutboxBatch().catch(() => {});

    return res.status(201).json({
      deduplicated: false,
      job,
    });
  } catch (err) {
    await client.query('ROLLBACK');
    console.error('Error ingesting job:', err);
    return res.status(500).json({ error: 'Failed to enqueue job' });
  } finally {
    client.release();
  }
});

// 3. List recent jobs (with optional status filter)
app.get('/jobs', async (req, res) => {
  const { status, limit = 50 } = req.query;
  const safeLimit = Math.min(Math.max(parseInt(limit, 10) || 50, 1), 200);

  try {
    const query = status
      ? 'SELECT * FROM jobs WHERE status = $1 ORDER BY created_at DESC LIMIT $2'
      : 'SELECT * FROM jobs ORDER BY created_at DESC LIMIT $1';
    const params = status ? [status, safeLimit] : [safeLimit];

    const { rows } = await pool.query(query, params);
    res.json({ count: rows.length, jobs: rows });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// 4. Get single job + delivery attempt logs
app.get('/jobs/:id', async (req, res) => {
  try {
    const jobRes = await pool.query('SELECT * FROM jobs WHERE id = $1', [req.params.id]);
    if (jobRes.rows.length === 0) {
      return res.status(404).json({ error: 'Job not found' });
    }

    const attemptsRes = await pool.query(
      'SELECT * FROM delivery_attempts WHERE job_id = $1 ORDER BY attempt_number ASC',
      [req.params.id]
    );

    res.json({
      job: jobRes.rows[0],
      attempts: attemptsRes.rows,
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});


// 5. Replay a failed or dead_letter job
app.post('/jobs/:id/retry', async (req, res) => {
  try {
    const { rows } = await pool.query(
      "UPDATE jobs SET status = 'pending', attempts = 0, next_run_at = NOW(), last_error = NULL, updated_at = NOW() WHERE id = $1 RETURNING *",
      [req.params.id]
    );
    if (rows.length === 0) {
      return res.status(404).json({ error: 'Job not found' });
    }
    const job = rows[0];
    await redis.lpush(`queue:${job.queue_name}`, job.id);
    res.json({ replayed: true, job });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

const PORT = process.env.PORT || 3001;
app.listen(PORT, () => {
  console.log(`Ingestion API listening on http://localhost:${PORT}`);
  startOutboxRelay(500);
});
