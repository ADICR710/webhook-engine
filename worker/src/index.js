const path = require('path');
require('dotenv').config({ path: path.resolve(__dirname, '../../.env') });
const crypto = require('crypto');
const axios = require('axios');
const { Pool } = require('pg');
const Redis = require('ioredis');

const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  max: 15,
});

const redis = new Redis(process.env.REDIS_URL, {
  maxRetriesPerRequest: 3,
});

const QUEUES = ['queue:webhooks', 'queue:default'];
const WEBHOOK_SECRET = process.env.WEBHOOK_SECRET || 'dev_secret';

function signPayload(timestamp, rawBody) {
  return crypto
    .createHmac('sha256', WEBHOOK_SECRET)
    .update(`${timestamp}.${rawBody}`)
    .digest('hex');
}

async function claimJob(jobId) {
  const res = await pool.query(
    `UPDATE jobs
     SET status = 'processing',
         attempts = attempts + 1,
         updated_at = NOW()
     WHERE id = $1
       AND status IN ('pending', 'failed')
     RETURNING *`,
    [jobId]
  );
  return res.rows[0] || null;
}

async function logAttempt(jobId, attemptNumber, { statusCode, responseBody, errorMessage, durationMs }) {
  await pool.query(
    `INSERT INTO delivery_attempts
       (job_id, attempt_number, status_code, response_body, error_message, duration_ms)
     VALUES ($1, $2, $3, $4, $5, $6)`,
    [
      jobId,
      attemptNumber,
      statusCode || null,
      responseBody ? String(responseBody).slice(0, 2000) : null,
      errorMessage ? String(errorMessage).slice(0, 1000) : null,
      durationMs,
    ]
  );
}

async function processJob(jobId) {
  const job = await claimJob(jobId);
  if (!job) {
    return;
  }

  const start = Date.now();
  const timestamp = Math.floor(Date.now() / 1000).toString();
  const rawBody = JSON.stringify({
    id: job.id,
    idempotency_key: job.idempotency_key,
    event: job.payload?.event || 'job.dispatch',
    payload: job.payload,
  });
  const signature = signPayload(timestamp, rawBody);

  try {
    const response = await axios.post(job.target_url, rawBody, {
      timeout: 5000,
      headers: {
        'Content-Type': 'application/json',
        'X-Webhook-Id': job.id,
        'X-Webhook-Timestamp': timestamp,
        'X-Webhook-Signature': `sha256=${signature}`,
      },
    });

    const durationMs = Date.now() - start;
    await logAttempt(job.id, job.attempts, {
      statusCode: response.status,
      responseBody: JSON.stringify(response.data),
      durationMs,
    });

    await pool.query(
      `UPDATE jobs
       SET status = 'completed',
           last_error = NULL,
           updated_at = NOW()
       WHERE id = $1`,
      [job.id]
    );

    console.log(`[COMPLETED] job=${job.id} status=${response.status} (${durationMs}ms)`);
  } catch (err) {
    const durationMs = Date.now() - start;
    const statusCode = err.response?.status || null;
    const responseBody = err.response?.data ? JSON.stringify(err.response.data) : null;
    const errorMessage = err.message || 'Delivery failed';

    await logAttempt(job.id, job.attempts, {
      statusCode,
      responseBody,
      errorMessage,
      durationMs,
    });

    if (job.attempts >= job.max_attempts) {
      await pool.query(
        `UPDATE jobs
         SET status = 'dead_letter',
             last_error = $2,
             updated_at = NOW()
         WHERE id = $1`,
        [job.id, errorMessage]
      );
      console.warn(`[DEAD_LETTER] job=${job.id} attempts=${job.attempts}/${job.max_attempts} err=${errorMessage}`);
    } else {
      const backoffSeconds = Math.pow(2, job.attempts);
      await pool.query(
        `UPDATE jobs
         SET status = 'failed',
             next_run_at = NOW() + ($2 || ' seconds')::interval,
             last_error = $3,
             updated_at = NOW()
         WHERE id = $1`,
        [job.id, backoffSeconds, errorMessage]
      );
      console.warn(
        `[RETRY_SCHEDULED] job=${job.id} attempt=${job.attempts}/${job.max_attempts} in=${backoffSeconds}s err=${errorMessage}`
      );
    }
  }
}

async function requeueDueRetries() {
  const { rows } = await pool.query(
    `UPDATE jobs
     SET status = 'pending',
         updated_at = NOW()
     WHERE status = 'failed'
       AND next_run_at <= NOW()
       AND attempts < max_attempts
     RETURNING id, queue_name`
  );

  for (const row of rows) {
    await redis.lpush(`queue:${row.queue_name}`, row.id);
  }
}

async function workerLoop() {
  console.log('Stateless webhook worker started. Listening on:', QUEUES.join(', '));
  setInterval(() => {
    requeueDueRetries().catch((err) => console.error('Retry sweeper error:', err.message));
  }, 1000);

  while (true) {
    try {
      const result = await redis.brpop(...QUEUES, 2);
      if (result) {
        const [, jobId] = result;
        await processJob(jobId);
      }
    } catch (err) {
      console.error('Worker loop error:', err.message);
      await new Promise((r) => setTimeout(r, 1000));
    }
  }
}

workerLoop();
