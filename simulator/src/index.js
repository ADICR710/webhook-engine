const path = require('path');
require('dotenv').config({ path: path.resolve(__dirname, '../../.env') });
const crypto = require('crypto');
const express = require('express');
const cors = require('cors');

const app = express();
app.use(cors());

app.use(
  express.json({
    verify: (req, _res, buf) => {
      req.rawBody = buf.toString('utf8');
    },
  })
);

const WEBHOOK_SECRET = process.env.WEBHOOK_SECRET || 'dev_secret';
let mode = 'normal'; // 'normal' | 'fail_500' | 'slow'
let delayMs = 2000;
const receivedEvents = [];

function verifySignature(timestamp, rawBody, signatureHeader) {
  if (!timestamp || !signatureHeader || !signatureHeader.startsWith('sha256=')) {
    return false;
  }
  const expectedHex = crypto
    .createHmac('sha256', WEBHOOK_SECRET)
    .update(`${timestamp}.${rawBody}`)
    .digest('hex');
  const providedHex = signatureHeader.slice('sha256='.length);

  const a = Buffer.from(expectedHex, 'hex');
  const b = Buffer.from(providedHex, 'hex');
  if (a.length !== b.length) return false;
  return crypto.timingSafeEqual(a, b);
}

app.get('/mode', (_req, res) => {
  res.json({ mode, delayMs, receivedCount: receivedEvents.length });
});

app.post('/mode', (req, res) => {
  const { mode: nextMode, delayMs: nextDelay } = req.body || {};
  if (nextMode && ['normal', 'fail_500', 'slow'].includes(nextMode)) {
    mode = nextMode;
  }
  if (typeof nextDelay === 'number' && nextDelay >= 0) {
    delayMs = nextDelay;
  }
  console.log(`[SIMULATOR] Mode updated -> mode=${mode}, delayMs=${delayMs}`);
  res.json({ mode, delayMs });
});

app.get('/events', (_req, res) => {
  res.json({ count: receivedEvents.length, events: receivedEvents.slice(-50) });
});

app.post('/webhook', async (req, res) => {
  const signatureHeader = req.header('X-Webhook-Signature');
  const timestamp = req.header('X-Webhook-Timestamp');
  const webhookId = req.header('X-Webhook-Id');
  const validSignature = verifySignature(timestamp, req.rawBody || '', signatureHeader);

  const entry = {
    receivedAt: new Date().toISOString(),
    webhookId,
    validSignature,
    mode,
    body: req.body,
  };
  receivedEvents.push(entry);

  if (mode === 'slow') {
    await new Promise((r) => setTimeout(r, delayMs));
  }

  if (mode === 'fail_500') {
    console.warn(`[SIMULATOR] Rejected webhook=${webhookId} (mode=fail_500, sigValid=${validSignature})`);
    return res.status(500).json({ error: 'Simulated downstream 500 error', validSignature });
  }

  console.log(`[SIMULATOR] Accepted webhook=${webhookId} (mode=${mode}, sigValid=${validSignature})`);
  return res.status(200).json({ received: true, webhookId, validSignature });
});

const SIM_PORT = 4001;
app.listen(SIM_PORT, () => {
  console.log(`Webhook Simulator listening on http://localhost:${SIM_PORT} (mode=${mode})`);
});
