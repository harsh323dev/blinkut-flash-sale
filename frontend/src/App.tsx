import { useEffect, useState } from 'react';

type TabId = 'demo' | 'observability' | 'ops' | 'dlq';

interface Product {
  id: string;
  store_id: string;
  name: string;
  price_paise: number;
  available: number;
  reserved: number;
  updated_at: string;
}

interface MetricsSummary {
  uptime_seconds: number;
  total_requests: number;
  rps: number;
  error_count: number;
  errors_4xx: number;
  errors_5xx: number;
  error_rate: number;
  p50_ms: number;
  p95_ms: number;
  p99_ms: number;
  dlq_count: number;
  routes: Array<{
    route: string;
    count: number;
    errors_4xx: number;
    errors_5xx: number;
    error_rate: number;
    p95_ms: number;
  }>;
  recent_logs: Array<{
    timestamp: string;
    level: string;
    method: string;
    route: string;
    statusCode: number;
    latencyMs: number;
    correlationId: string;
    message: string;
  }>;
}

interface OpsDiagnosis {
  question: string;
  answer: string;
  root_cause: string;
  confidence: string;
  matching_error_count: number;
  correlation_ids: string[];
  recommendations: string[];
  provider: string;
}

interface DlqMessage {
  dlq_stream_id: string;
  event_id: string;
  event_type: string;
  store_id: string;
  product_id: string;
  attempts: number;
  error_message: string;
  payload: Record<string, unknown>;
}

export default function App() {
  const [activeTab, setActiveTab] = useState<TabId>('demo');

  // Tab 1: Flash Sale Demo state
  const [storeId, setStoreId] = useState('store_demo_1');
  const [productId, setProductId] = useState('prod_festival_drop');
  const [seedStock, setSeedStock] = useState(10);
  const [userToken, setUserToken] = useState('');
  const [userId, setUserId] = useState('');
  const [catalogSource, setCatalogSource] = useState('');
  const [products, setProducts] = useState<Product[]>([]);
  const [waitingRoom, setWaitingRoom] = useState<{
    token: string;
    position: number;
    status: string;
    admitted: boolean;
  } | null>(null);
  const [reservationId, setReservationId] = useState('');
  const [expiresAt, setExpiresAt] = useState('');
  const [paymentMode, setPaymentMode] = useState<'succeed' | 'fail' | 'timeout'>('succeed');
  const [order, setOrder] = useState<{
    id: string;
    status: string;
    failure_reason?: string | null;
  } | null>(null);
  const [demoNotice, setDemoNotice] = useState<{ type: 'success' | 'error'; text: string } | null>(
    null,
  );

  // Tab 2: Observability state
  const [metrics, setMetrics] = useState<MetricsSummary | null>(null);
  const [autoRefresh, setAutoRefresh] = useState(true);
  const [metricsUpdatedAt, setMetricsUpdatedAt] = useState('');
  const [metricsLoading, setMetricsLoading] = useState(false);

  // Tab 3: AI Ops Copilot state
  const [opsQuestion, setOpsQuestion] = useState('Why did checkout errors spike?');
  const [opsDiagnosis, setOpsDiagnosis] = useState<OpsDiagnosis | null>(null);
  const [opsStatus, setOpsStatus] = useState('');

  // Tab 4: DLQ Inspector state
  const [dlqMessages, setDlqMessages] = useState<DlqMessage[]>([]);
  const [dlqStatus, setDlqStatus] = useState('');

  async function refreshCatalog(targetStore = storeId) {
    try {
      const res = await fetch(`/api/stores/${encodeURIComponent(targetStore)}/products`);
      if (res.ok) {
        const data = await res.json();
        setCatalogSource(data.source);
        setProducts(data.products ?? []);
      }
    } catch {
      // Ignore background refresh error
    }
  }

  async function refreshMetrics() {
    setMetricsLoading(true);
    try {
      const res = await fetch('/api/metrics/summary');
      if (res.ok) {
        setMetrics(await res.json());
        setMetricsUpdatedAt(new Date().toLocaleTimeString());
      }
    } catch {
      // Ignore
    } finally {
      setMetricsLoading(false);
    }
  }

  async function handleResetMetrics() {
    setMetricsLoading(true);
    try {
      await fetch('/api/ops/reset', { method: 'POST' });
      await refreshMetrics();
    } finally {
      setMetricsLoading(false);
    }
  }

  async function refreshDlq() {
    try {
      const res = await fetch('/api/admin/dlq');
      if (res.ok) {
        const data = await res.json();
        setDlqMessages(data.messages ?? []);
      }
    } catch {
      // Ignore
    }
  }

  useEffect(() => {
    refreshCatalog();
    refreshMetrics();
    refreshDlq();
  }, []);

  useEffect(() => {
    if (!autoRefresh) return;
    const timer = setInterval(() => {
      if (activeTab === 'observability') refreshMetrics();
      if (activeTab === 'demo') refreshCatalog();
      if (activeTab === 'dlq') refreshDlq();
    }, 2000);
    return () => clearInterval(timer);
  }, [activeTab, autoRefresh, storeId]);

  async function handleSeedStock() {
    setDemoNotice(null);
    const res = await fetch('/api/eval/setup', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        store_id: storeId,
        product_id: productId,
        stock: Number(seedStock),
        users: 3,
        product_name: 'Diwali Mega Flash Box',
        price_paise: 49900,
      }),
    });
    const data = await res.json();
    if (!res.ok) {
      setDemoNotice({ type: 'error', text: data.message ?? 'Setup failed' });
      return;
    }
    setUserId(data.users[0].id);
    setUserToken(data.users[0].token);
    setReservationId('');
    setOrder(null);
    setDemoNotice({
      type: 'success',
      text: `Seeded ${seedStock} units for ${productId} at ${storeId}. Active buyer JWT: ${data.users[0].id}`,
    });
    await refreshCatalog(storeId);
  }

  async function handleJoinWaitingRoom() {
    setDemoNotice(null);
    const res = await fetch('/api/waiting-room/join', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        store_id: storeId,
        product_id: productId,
        user_id: userId || 'demo_guest',
      }),
    });
    const data = await res.json();
    setWaitingRoom(data);
  }

  async function handleReserve() {
    setDemoNotice(null);
    if (!userToken) {
      setDemoNotice({ type: 'error', text: 'Click "Seed Stock & User JWT" first.' });
      return;
    }
    const res = await fetch('/api/cart/reserve', {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${userToken}`,
      },
      body: JSON.stringify({ store_id: storeId, product_id: productId, qty: 1 }),
    });
    const data = await res.json();
    if (!res.ok) {
      setDemoNotice({ type: 'error', text: `${res.status}: ${data.message ?? 'Reserve failed'}` });
      return;
    }
    setReservationId(data.reservation_id);
    setExpiresAt(data.expires_at);
    setDemoNotice({
      type: 'success',
      text: `Reserved 1 unit! Reservation ID: ${data.reservation_id}`,
    });
    await refreshCatalog(storeId);
  }

  async function handleCheckout() {
    setDemoNotice(null);
    if (!reservationId) {
      setDemoNotice({ type: 'error', text: 'Reserve stock first.' });
      return;
    }
    const idemKey = `ui-${crypto.randomUUID()}`;
    const res = await fetch('/api/checkout', {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${userToken}`,
        'idempotency-key': idemKey,
      },
      body: JSON.stringify({
        reservation_id: reservationId,
        simulate_payment: paymentMode,
      }),
    });
    const data = await res.json();
    if (!res.ok) {
      setDemoNotice({ type: 'error', text: `${res.status}: ${data.message ?? 'Checkout failed'}` });
      return;
    }
    setOrder(data);
    setDemoNotice({
      type: 'success',
      text: `Order ${data.id} created (status=${data.status}). Polling webhook confirmation...`,
    });

    setTimeout(async () => {
      const orderRes = await fetch(`/api/orders/${data.id}`);
      if (orderRes.ok) {
        setOrder(await orderRes.json());
      }
      await refreshCatalog(storeId);
    }, 350);
  }

  async function handleAskOps(questionText = opsQuestion) {
    setOpsStatus('Analyzing telemetry & logs...');
    const res = await fetch('/api/ops/ask', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ question: questionText }),
    });
    const data = await res.json();
    setOpsDiagnosis(data);
    setOpsStatus('');
    await refreshMetrics();
  }

  async function handleTriggerSpike() {
    setOpsStatus('Injecting simulated checkout 502 spike...');
    await fetch('/api/eval/simulate-error-spike', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        route: '/api/checkout',
        count: 8,
        status_code: 502,
        error_message: 'Simulated payment gateway 502 spike during flash sale',
      }),
    });
    setOpsStatus('Simulated 8 checkout 502 errors. Click "Ask AI Ops" or preset to diagnose.');
    await refreshMetrics();
  }

  async function handleReplayDlq() {
    setDlqStatus('Replaying DLQ messages...');
    const res = await fetch('/api/admin/dlq/replay', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({}),
    });
    const data = await res.json();
    setDlqStatus(`Replayed ${data.replayed_count} event(s) back to Redis Streams.`);
    await refreshDlq();
    await refreshCatalog(storeId);
  }

  return (
    <div className="app-shell">
      <header className="topbar">
        <div className="brand">
          <h1>
            ⚡ Blinkut Flash Sale
            <span className="pill amber">Zero-Oversell Control Plane</span>
          </h1>
          <p>
            Atomic Postgres Locking · Checkout Saga + HMAC · Outbox + Redis Streams · RED + AI Ops
            MCP
          </p>
        </div>
        <div style={{ display: 'flex', gap: 8, alignItems: 'center' }}>
          <span className="pill green">Gateway :3000</span>
          <span className="pill blue">CQRS: {catalogSource || 'ready'}</span>
        </div>
      </header>

      <nav className="tabs">
        <button
          className={`tab-btn ${activeTab === 'demo' ? 'active' : ''}`}
          onClick={() => setActiveTab('demo')}
        >
          1. Flash Sale Demo
        </button>
        <button
          className={`tab-btn ${activeTab === 'observability' ? 'active' : ''}`}
          onClick={() => {
            setActiveTab('observability');
            refreshMetrics();
          }}
        >
          2. Observability & RED Metrics
        </button>
        <button
          className={`tab-btn ${activeTab === 'ops' ? 'active' : ''}`}
          onClick={() => setActiveTab('ops')}
        >
          3. AI Ops Copilot
        </button>
        <button
          className={`tab-btn ${activeTab === 'dlq' ? 'active' : ''}`}
          onClick={() => {
            setActiveTab('dlq');
            refreshDlq();
          }}
        >
          4. DLQ Inspector & Replay ({dlqMessages.length})
        </button>
      </nav>

      {activeTab === 'demo' && (
        <div className="grid-2">
          <section className="card">
            <h2>Step 1 — Seed Stock & Waiting Room</h2>
            <div className="form-row">
              <label>
                Store ID
                <input value={storeId} onChange={(e) => setStoreId(e.target.value)} />
              </label>
              <label>
                Product ID
                <input value={productId} onChange={(e) => setProductId(e.target.value)} />
              </label>
              <label>
                Stock
                <input
                  type="number"
                  min={0}
                  value={seedStock}
                  onChange={(e) => setSeedStock(Number(e.target.value))}
                />
              </label>
            </div>
            <div style={{ display: 'flex', flexWrap: 'wrap', gap: 8 }}>
              <button className="btn primary" onClick={handleSeedStock}>
                Seed Stock & User JWT
              </button>
              <button className="btn" onClick={handleJoinWaitingRoom}>
                Join Waiting Room
              </button>
              <button className="btn" onClick={() => refreshCatalog(storeId)}>
                Refresh Catalog
              </button>
            </div>

            {waitingRoom && (
              <div className="alert success">
                Waiting Room: <strong>{waitingRoom.status}</strong> (Position #{waitingRoom.position}
                , Token <span className="mono">{waitingRoom.token.slice(0, 8)}</span>)
              </div>
            )}

            <h3 style={{ marginTop: 18 }}>CQRS Catalog Read Model ({catalogSource || '—'})</h3>
            <div className="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>Product</th>
                    <th>Available</th>
                    <th>Reserved</th>
                  </tr>
                </thead>
                <tbody>
                  {products.length === 0 ? (
                    <tr>
                      <td colSpan={3} style={{ color: 'var(--muted)' }}>
                        No products seeded yet for {storeId}.
                      </td>
                    </tr>
                  ) : (
                    products.map((p) => (
                      <tr key={p.id}>
                        <td className="mono">{p.id}</td>
                        <td>
                          <span className={`pill ${p.available > 0 ? 'green' : 'red'}`}>
                            {p.available}
                          </span>
                        </td>
                        <td>{p.reserved}</td>
                      </tr>
                    ))
                  )}
                </tbody>
              </table>
            </div>
          </section>

          <section className="card">
            <h2>Step 2 — Atomic Reserve & Checkout Saga</h2>
            <div style={{ display: 'flex', flexWrap: 'wrap', gap: 8, marginBottom: 14 }}>
              <button className="btn primary" onClick={handleReserve}>
                Reserve 1 Unit (JWT)
              </button>
            </div>
            {reservationId && (
              <div className="alert">
                <div>
                  <strong>Reservation:</strong> <span className="mono">{reservationId}</span>
                </div>
                <div>
                  <strong>Expires:</strong> <span className="mono">{expiresAt}</span>
                </div>
              </div>
            )}

            <div className="form-row" style={{ marginTop: 14 }}>
              <label>
                Payment Provider Outcome
                <select
                  value={paymentMode}
                  onChange={(e) =>
                    setPaymentMode(e.target.value as 'succeed' | 'fail' | 'timeout')
                  }
                >
                  <option value="succeed">SUCCEED (Confirm Order)</option>
                  <option value="fail">FAIL (Saga Compensation -&gt; Release Stock)</option>
                  <option value="timeout">TIMEOUT (Saga Compensation -&gt; Release Stock)</option>
                </select>
              </label>
            </div>
            <button className="btn primary" onClick={handleCheckout}>
              Checkout with Idempotency-Key
            </button>

            {order && (
              <div
                className={`alert ${order.status === 'CONFIRMED' ? 'success' : order.status === 'FAILED' ? 'error' : ''}`}
              >
                <strong>Order ID:</strong> <span className="mono">{order.id}</span>
                <br />
                <strong>Status:</strong> {order.status}
                {order.failure_reason ? ` (${order.failure_reason})` : ''}
              </div>
            )}

            {demoNotice && (
              <div className={`alert ${demoNotice.type}`}>{demoNotice.text}</div>
            )}
          </section>
        </div>
      )}

      {activeTab === 'observability' && (
        <div>
          <div style={{ display: 'flex', justifyContent: 'space-between', flexWrap: 'wrap', gap: 10, marginBottom: 14, alignItems: 'center' }}>
            <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap', alignItems: 'center' }}>
              <button className="btn primary" onClick={refreshMetrics} disabled={metricsLoading}>
                {metricsLoading ? 'Refreshing...' : 'Refresh Metrics'}
              </button>
              <button className="btn danger" onClick={handleResetMetrics} disabled={metricsLoading}>
                Reset Metrics
              </button>
              <a className="btn" href="/metrics" target="_blank" rel="noreferrer">
                Open Raw /metrics
              </a>
              {metricsUpdatedAt && (
                <span style={{ color: 'var(--muted)', fontSize: '0.8rem' }}>
                  Updated {metricsUpdatedAt}
                </span>
              )}
            </div>
            <label style={{ flex: 'none', flexDirection: 'row', alignItems: 'center', gap: 8 }}>
              <input
                type="checkbox"
                checked={autoRefresh}
                onChange={(e) => setAutoRefresh(e.target.checked)}
              />
              Auto-refresh (2s)
            </label>
          </div>

          <div className="grid-4">
            <div className="stat-card">
              <div className="stat-label">Rate (RPS)</div>
              <div className="stat-value">{metrics?.rps ?? 0}</div>
            </div>
            <div className="stat-card">
              <div className="stat-label">Error Rate</div>
              <div className="stat-value">
                {((metrics?.error_rate ?? 0) * 100).toFixed(2)}%
              </div>
            </div>
            <div className="stat-card">
              <div className="stat-label">p95 Latency</div>
              <div className="stat-value">{metrics?.p95_ms ?? 0} ms</div>
            </div>
            <div className="stat-card">
              <div className="stat-label">Total Requests / DLQ</div>
              <div className="stat-value">
                {metrics?.total_requests ?? 0} / {metrics?.dlq_count ?? 0}
              </div>
            </div>
          </div>

          <div className="card">
            <h3>Recent Structured Logs (X-Correlation-ID)</h3>
            <div className="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>Time</th>
                    <th>Status</th>
                    <th>Route</th>
                    <th>Latency</th>
                    <th>Correlation ID</th>
                  </tr>
                </thead>
                <tbody>
                  {(metrics?.recent_logs ?? []).slice(0, 15).map((log, i) => (
                    <tr key={`${log.correlationId}-${i}`}>
                      <td className="mono">{new Date(log.timestamp).toLocaleTimeString()}</td>
                      <td>
                        <span
                          className={`pill ${log.statusCode >= 500 ? 'red' : log.statusCode >= 400 ? 'amber' : 'green'}`}
                        >
                          {log.statusCode}
                        </span>
                      </td>
                      <td className="mono">
                        {log.method} {log.route}
                      </td>
                      <td>{log.latencyMs} ms</td>
                      <td className="mono">{log.correlationId}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        </div>
      )}

      {activeTab === 'ops' && (
        <div className="card">
          <div style={{ display: 'flex', justifyContent: 'space-between', flexWrap: 'wrap', gap: 10, marginBottom: 10 }}>
            <h2 style={{ margin: 0 }}>AI Ops Copilot (Logs + RED Metrics + Inventory + DLQ)</h2>
            <span className="pill blue">MCP Tools: query_logs · get_red_metrics · diagnose_spike</span>
          </div>
          <p style={{ margin: '0 0 12px', color: 'var(--muted)', fontSize: '0.86rem' }}>
            Ask about error spikes, slowest p95 endpoints, DLQ backlog, inventory oversell audits, or paste an X-Correlation-ID.
            Uses deterministic RCA for free (or Gemini/Groq automatically if GEMINI_API_KEY / GROQ_API_KEY is set).
          </p>
          <div style={{ display: 'flex', flexWrap: 'wrap', gap: 8, marginBottom: 12 }}>
            {[
              'Why did checkout errors spike?',
              'Which endpoint has the highest p95 latency?',
              'Are there any poisoned events in the DLQ?',
              'Did any oversell happen? Audit inventory & orders',
              'What is our current RPS and error rate?',
            ].map((preset) => (
              <button
                key={preset}
                className="btn"
                onClick={() => {
                  setOpsQuestion(preset);
                }}
              >
                {preset}
              </button>
            ))}
            <button className="btn danger" onClick={handleTriggerSpike}>
              Trigger Simulated Error Spike
            </button>
          </div>

          <div className="form-row">
            <input
              style={{ flex: 1 }}
              value={opsQuestion}
              onChange={(e) => setOpsQuestion(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === 'Enter') handleAskOps();
              }}
              placeholder="Ask about spikes, latency, DLQ, or correlation IDs..."
            />
            <button className="btn primary" onClick={() => handleAskOps()}>
              Ask AI Ops
            </button>
          </div>

          {opsStatus && <div className="alert">{opsStatus}</div>}

          {opsDiagnosis && (
            <div className="alert success" style={{ marginTop: 14 }}>
              <div>
                <strong>Root Cause ({opsDiagnosis.provider}):</strong> {opsDiagnosis.root_cause}
              </div>
              <div style={{ marginTop: 8 }}>{opsDiagnosis.answer}</div>
              {opsDiagnosis.correlation_ids.length > 0 && (
                <div style={{ marginTop: 10 }}>
                  <strong>Correlation IDs:</strong>{' '}
                  <span className="mono">{opsDiagnosis.correlation_ids.join(', ')}</span>
                </div>
              )}
              {opsDiagnosis.recommendations.length > 0 && (
                <div style={{ marginTop: 10 }}>
                  <strong>Recommendations:</strong> {opsDiagnosis.recommendations.join(' | ')}
                </div>
              )}
            </div>
          )}
        </div>
      )}

      {activeTab === 'dlq' && (
        <div className="card">
          <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
            <h2>Dead-Letter Queue (events:dlq)</h2>
            <div style={{ display: 'flex', gap: 8 }}>
              <button className="btn" onClick={refreshDlq}>
                Refresh DLQ
              </button>
              <button className="btn primary" onClick={handleReplayDlq}>
                Replay All DLQ Events
              </button>
            </div>
          </div>
          {dlqStatus && <div className="alert success">{dlqStatus}</div>}
          <div className="table-wrap" style={{ marginTop: 12 }}>
            <table>
              <thead>
                <tr>
                  <th>Event ID</th>
                  <th>Type</th>
                  <th>Product</th>
                  <th>Attempts</th>
                  <th>Error</th>
                </tr>
              </thead>
              <tbody>
                {dlqMessages.length === 0 ? (
                  <tr>
                    <td colSpan={5} style={{ color: 'var(--muted)' }}>
                      DLQ is clean (0 poisoned events).
                    </td>
                  </tr>
                ) : (
                  dlqMessages.map((msg) => (
                    <tr key={msg.dlq_stream_id}>
                      <td className="mono">{msg.event_id}</td>
                      <td>{msg.event_type}</td>
                      <td className="mono">{msg.product_id}</td>
                      <td>{msg.attempts}</td>
                      <td>{msg.error_message}</td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>
        </div>
      )}
    </div>
  );
}
