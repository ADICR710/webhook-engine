import { useEffect, useState } from 'react';

const API_BASE = 'http://localhost:3001';
const SIM_BASE = 'http://localhost:4001';

export default function App() {
  const [jobs, setJobs] = useState([]);
  const [statusFilter, setStatusFilter] = useState('');
  const [selectedJob, setSelectedJob] = useState(null);
  const [simState, setSimState] = useState({ mode: 'normal', delayMs: 2000 });
  const [targetUrl, setTargetUrl] = useState('http://localhost:4001/webhook');
  const [queueName, setQueueName] = useState('webhooks');
  const [eventName, setEventName] = useState('order.created');
  const [amount, setAmount] = useState('1999');
  const [busy, setBusy] = useState(false);
  const [banner, setBanner] = useState('');

  async function loadJobs(activeStatus = statusFilter) {
    try {
      const qs = activeStatus ? `?status=${encodeURIComponent(activeStatus)}&limit=30` : '?limit=30';
      const res = await fetch(`${API_BASE}/jobs${qs}`);
      if (res.ok) {
        const data = await res.json();
        setJobs(data.jobs || []);
      }
      if (selectedJob?.job?.id) {
        const detailRes = await fetch(`${API_BASE}/jobs/${selectedJob.job.id}`);
        if (detailRes.ok) {
          setSelectedJob(await detailRes.json());
        }
      }
    } catch {
      // API unreachable
    }
  }

  async function loadSim() {
    try {
      const res = await fetch(`${SIM_BASE}/mode`);
      if (res.ok) {
        const d = await res.json();
        setSimState({ mode: d.mode, delayMs: d.delayMs });
      }
    } catch {
      // Simulator unreachable
    }
  }

  async function inspectJob(id) {
    const res = await fetch(`${API_BASE}/jobs/${id}`);
    if (res.ok) {
      setSelectedJob(await res.json());
    }
  }

  async function handleCreateJob(e) {
    e.preventDefault();
    setBusy(true);
    setBanner('');
    try {
      const idemKey = `ui-${Date.now()}`;
      const res = await fetch(`${API_BASE}/jobs`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'Idempotency-Key': idemKey,
        },
        body: JSON.stringify({
          queue_name: queueName,
          target_url: targetUrl,
          max_attempts: 3,
          payload: { event: eventName, amount: Number(amount) || 0 },
        }),
      });
      const data = await res.json();
      setBanner(`Enqueued job ${data.job.id} (idempotency: ${idemKey})`);
      await loadJobs();
      await inspectJob(data.job.id);
    } finally {
      setBusy(false);
    }
  }

  async function handleReplay(id) {
    setBusy(true);
    try {
      await fetch(`${API_BASE}/jobs/${id}/retry`, { method: 'POST' });
      setBanner(`Replayed job ${id}`);
      setTimeout(() => {
        loadJobs();
      }, 600);
    } finally {
      setBusy(false);
    }
  }

  async function handleSimMode(nextMode) {
    const res = await fetch(`${SIM_BASE}/mode`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ mode: nextMode, delayMs: simState.delayMs }),
    });
    if (res.ok) {
      const d = await res.json();
      setSimState({ mode: d.mode, delayMs: d.delayMs });
      setBanner(`Simulator switched to ${d.mode}`);
    }
  }

  useEffect(() => {
    loadJobs();
    loadSim();
    const timer = setInterval(() => {
      loadJobs();
      loadSim();
    }, 2500);
    return () => clearInterval(timer);
  }, [statusFilter]);

  return (
    <div className="container">
      <header className="header">
        <div>
          <h1>Webhook &amp; Job Queue Monitor</h1>
          <p className="muted">Transactional Outbox &bull; HMAC-SHA256 &bull; Backoff Retries &bull; DLQ</p>
        </div>
        <div className="sim-box">
          <span className="muted">Simulator: <strong>{simState.mode}</strong></span>
          {['normal', 'fail_500', 'slow'].map((m) => (
            <button
              key={m}
              className={simState.mode === m ? 'active' : ''}
              onClick={() => handleSimMode(m)}
            >
              {m}
            </button>
          ))}
        </div>
      </header>

      {banner && <div className="banner">{banner}</div>}

      <form className="card form-grid" onSubmit={handleCreateJob}>
        <input
          value={queueName}
          onChange={(e) => setQueueName(e.target.value)}
          placeholder="Queue name"
          required
        />
        <input
          value={targetUrl}
          onChange={(e) => setTargetUrl(e.target.value)}
          placeholder="Target webhook URL"
          required
        />
        <input
          value={eventName}
          onChange={(e) => setEventName(e.target.value)}
          placeholder="Event name"
          required
        />
        <input
          type="number"
          value={amount}
          onChange={(e) => setAmount(e.target.value)}
          placeholder="Amount"
        />
        <button type="submit" className="primary" disabled={busy}>
          Enqueue Job
        </button>
      </form>

      <div className="filters">
        {['', 'pending', 'processing', 'completed', 'failed', 'dead_letter'].map((st) => (
          <button
            key={st || 'all'}
            className={statusFilter === st ? 'active' : ''}
            onClick={() => setStatusFilter(st)}
          >
            {st || 'all'}
          </button>
        ))}
        <button onClick={() => loadJobs()}>Refresh</button>
      </div>

      <div className="grid-2">
        <section className="card">
          <h2>Jobs ({jobs.length})</h2>
          <table>
            <thead>
              <tr>
                <th>Key / ID</th>
                <th>Status</th>
                <th>Attempts</th>
                <th>Action</th>
              </tr>
            </thead>
            <tbody>
              {jobs.map((j) => (
                <tr
                  key={j.id}
                  onClick={() => inspectJob(j.id)}
                  className={selectedJob?.job?.id === j.id ? 'selected' : ''}
                >
                  <td>
                    <div><strong>{j.idempotency_key}</strong></div>
                    <div className="mono small">{j.id.slice(0, 8)}...</div>
                  </td>
                  <td><span className={`badge ${j.status}`}>{j.status}</span></td>
                  <td>{j.attempts}/{j.max_attempts}</td>
                  <td onClick={(e) => e.stopPropagation()}>
                    <button onClick={() => handleReplay(j.id)} disabled={busy}>
                      Replay
                    </button>
                  </td>
                </tr>
              ))}
              {jobs.length === 0 && (
                <tr><td colSpan="4" className="muted">No jobs found</td></tr>
              )}
            </tbody>
          </table>
        </section>

        <section className="card">
          <h2>Delivery Attempts</h2>
          {!selectedJob ? (
            <p className="muted">Select a job on the left to inspect its delivery log.</p>
          ) : (
            <div>
              <div className="meta">
                <div><strong>ID:</strong> <span className="mono small">{selectedJob.job.id}</span></div>
                <div><strong>Target:</strong> <span className="small">{selectedJob.job.target_url}</span></div>
                <div><strong>Status:</strong> <span className={`badge ${selectedJob.job.status}`}>{selectedJob.job.status}</span></div>
                {selectedJob.job.last_error && (
                  <div className="error-text"><strong>Last Error:</strong> {selectedJob.job.last_error}</div>
                )}
              </div>

              <h3>Attempts ({selectedJob.attempts.length})</h3>
              {selectedJob.attempts.length === 0 ? (
                <p className="muted">No attempts recorded yet.</p>
              ) : (
                <div className="attempts-list">
                  {selectedJob.attempts.map((a) => (
                    <div key={a.id} className="attempt-item">
                      <div>
                        <strong>#{a.attempt_number}</strong> &bull; HTTP <strong>{a.status_code ?? 'ERR'}</strong> &bull; {a.duration_ms}ms
                      </div>
                      <div className="muted small">{a.attempted_at}</div>
                      {a.error_message && <div className="error-text small">{a.error_message}</div>}
                    </div>
                  ))}
                </div>
              )}
            </div>
          )}
        </section>
      </div>
    </div>
  );
}
