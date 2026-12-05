const { pool } = require('./db');
const { redis } = require('./redis');

async function flushOutboxBatch(batchSize = 50) {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    const { rows } = await client.query(
      `SELECT id, job_id, queue_name
       FROM outbox_events
       WHERE published_at IS NULL
       ORDER BY created_at ASC
       LIMIT $1
       FOR UPDATE SKIP LOCKED`,
      [batchSize]
    );

    if (rows.length === 0) {
      await client.query('COMMIT');
      return 0;
    }

    const pipeline = redis.pipeline();
    for (const row of rows) {
      pipeline.lpush(`queue:${row.queue_name}`, row.job_id);
    }
    await pipeline.exec();

    const ids = rows.map((r) => r.id);
    await client.query(
      `UPDATE outbox_events
       SET published_at = NOW()
       WHERE id = ANY($1::uuid[])`,
      [ids]
    );

    await client.query('COMMIT');
    return rows.length;
  } catch (err) {
    await client.query('ROLLBACK');
    console.error('Outbox relay batch error:', err.message);
    return 0;
  } finally {
    client.release();
  }
}

function startOutboxRelay(intervalMs = 500) {
  const timer = setInterval(async () => {
    await flushOutboxBatch();
  }, intervalMs);
  return () => clearInterval(timer);
}

module.exports = { flushOutboxBatch, startOutboxRelay };
