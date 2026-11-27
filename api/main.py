import asyncio
import json
from datetime import datetime
from typing import List

import psycopg2
import psycopg2.extras
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse

app = FastAPI(
    title="DataSentinel Dashboard",
    description="Real-Time DAMA-Aligned Data Quality Monitoring",
    version="1.0.0",
)

DB_CONFIG = dict(
    host="localhost",
    port=5432,
    dbname="datasentinel_dw",
    user="datasentinel",
    password="datasentinel123",
)

RULE_LABELS = {
    "R01": "Null CustomerID (Completeness)",
    "R02": "Negative Quantity (Validity)",
    "R03": "Invalid UnitPrice ≤ 0 (Validity)",
    "R04": "Future InvoiceDate (Timeliness)",
    "R05": "Invalid Country (Consistency)",
    "R06": "Missing StockCode (Completeness)",
    "R07": "Missing Description (Completeness)",
    "R08": "Invalid InvoiceNo Format (Validity)",
    "R09": "Cancelled Invoice +ve Qty (Consistency)",
    "R10": "Duplicate InvoiceNo+SKU (Uniqueness)",
    "R11": "UnitPrice Outlier >£10k (Accuracy)",
    "R12": "Stream Lag >60s (Timeliness)",
}

def get_conn():
    return psycopg2.connect(**DB_CONFIG)


def fetch_stats() -> dict:
    """Return violation counts grouped by rule_code."""
    try:
        conn = get_conn()
        cur  = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("""
            SELECT rule_code, COUNT(*) AS count
            FROM fact_violations
            GROUP BY rule_code
            ORDER BY count DESC
        """)
        rows = cur.fetchall()
        cur.execute("SELECT COUNT(*) AS total FROM fact_violations")
        total = cur.fetchone()["total"]
        conn.close()

        by_rule = {r["rule_code"]: int(r["count"]) for r in rows}
        # Fill zeros for rules not yet seen
        for rcode in RULE_LABELS:
            by_rule.setdefault(rcode, 0)

        return {
            "total_violations": total,
            "by_rule": by_rule,
            "timestamp": datetime.utcnow().isoformat(),
        }
    except Exception as e:
        return {"error": str(e), "total_violations": 0, "by_rule": {}, "timestamp": datetime.utcnow().isoformat()}


def fetch_recent(limit: int = 20) -> List[dict]:
    """Return the most recent violations from PostgreSQL."""
    try:
        conn = get_conn()
        cur  = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("""
            SELECT id, invoice_no, stock_code, rule_code,
                   violation_ts, raw_record
            FROM fact_violations
            ORDER BY violation_ts DESC
            LIMIT %s
        """, (limit,))
        rows = cur.fetchall()
        conn.close()
        result = []
        for r in rows:
            result.append({
                "id":           r["id"],
                "invoice_no":   r["invoice_no"],
                "stock_code":   r["stock_code"],
                "rule_code":    r["rule_code"],
                "rule_label":   RULE_LABELS.get(r["rule_code"], r["rule_code"]),
                "violation_ts": r["violation_ts"].isoformat() if r["violation_ts"] else "",
            })
        return result
    except Exception as e:
        return [{"error": str(e)}]



# ── REST endpoints ──

@app.get("/api/stats")
def api_stats():
    return fetch_stats()


@app.get("/api/recent")
def api_recent():
    return fetch_recent(20)





@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    try:
        while True:
            data = fetch_stats()
            await websocket.send_text(json.dumps(data))
            await asyncio.sleep(3)   # push update every 3 seconds
    except WebSocketDisconnect:
        pass
    except Exception:
        pass




DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>DataSentinel — Real-Time Quality Dashboard</title>
<style>
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body { font-family: 'Segoe UI', Arial, sans-serif; background: #0f1117; color: #e0e0e0; }
  header { background: #1a1d2e; padding: 18px 32px; border-bottom: 2px solid #2d6aee;
           display: flex; justify-content: space-between; align-items: center; }
  header h1 { font-size: 1.4rem; color: #fff; }
  header h1 span { color: #2d6aee; }
  #status { font-size: 0.8rem; padding: 4px 12px; border-radius: 12px;
            background: #1e3a1e; color: #4caf50; border: 1px solid #4caf50; }
  #status.err { background: #3a1e1e; color: #f44336; border-color: #f44336; }
  .grid { display: grid; grid-template-columns: 1fr 1fr; gap: 20px; padding: 24px 32px; }
  .card { background: #1a1d2e; border-radius: 10px; padding: 20px;
          border: 1px solid #2a2d3e; }
  .card h2 { font-size: 0.95rem; color: #8891a5; margin-bottom: 16px;
             text-transform: uppercase; letter-spacing: 1px; }
  #total-box { text-align: center; padding: 32px 20px; }
  #total-count { font-size: 4rem; font-weight: 700; color: #f44336; }
  #total-label { color: #8891a5; margin-top: 6px; }
  #updated { font-size: 0.75rem; color: #555; margin-top: 8px; }
  .rule-row { display: flex; align-items: center; margin-bottom: 10px; }
  .rule-id { font-size: 0.75rem; font-weight: 700; color: #2d6aee;
             width: 36px; flex-shrink: 0; }
  .rule-label { font-size: 0.8rem; color: #b0b8cc; flex: 1; margin: 0 10px; }
  .bar-wrap { width: 120px; background: #2a2d3e; border-radius: 4px; height: 8px;
              flex-shrink: 0; margin-right: 8px; }
  .bar-fill { height: 8px; border-radius: 4px; background: #2d6aee;
              transition: width 0.5s ease; }
  .rule-count { font-size: 0.8rem; font-weight: 600; color: #e0e0e0;
                width: 48px; text-align: right; flex-shrink: 0; }
  table { width: 100%; border-collapse: collapse; font-size: 0.82rem; }
  th { text-align: left; padding: 8px 10px; color: #8891a5;
       border-bottom: 1px solid #2a2d3e; font-weight: 600; }
  td { padding: 7px 10px; border-bottom: 1px solid #1e2130; }
  tr:hover td { background: #1e2235; }
  .badge { display: inline-block; padding: 2px 8px; border-radius: 10px;
           font-size: 0.72rem; font-weight: 700; background: #1e3050; color: #2d6aee; }
  .full { grid-column: 1 / -1; }
</style>
</head>
<body>
<header>
  <h1>Data<span>Sentinel</span> &nbsp;|&nbsp; Real-Time Quality Dashboard</h1>
  <span id="status">● Connecting…</span>
</header>

<div class="grid">
  <!-- Total violations KPI -->
  <div class="card" id="total-box">
    <h2>Total Violations</h2>
    <div id="total-count">—</div>
    <div id="total-label">violations detected</div>
    <div id="updated"></div>
  </div>

  <!-- Rule breakdown bars -->
  <div class="card">
    <h2>Violations by DAMA Rule</h2>
    <div id="rule-bars"></div>
  </div>

  <!-- Recent violations table -->
  <div class="card full">
    <h2>Recent Violations (last 20)</h2>
    <table>
      <thead>
        <tr>
          <th>#</th><th>Invoice No</th><th>Stock Code</th>
          <th>Rule</th><th>Description</th><th>Timestamp</th>
        </tr>
      </thead>
      <tbody id="recent-tbody">
        <tr><td colspan="6" style="color:#555;text-align:center">Loading…</td></tr>
      </tbody>
    </table>
  </div>
</div>

<script>
const RULE_LABELS = """ + json.dumps(RULE_LABELS) + """;

// ── WebSocket for live stats ──────────────────────────────────────────────────
function connectWS() {
  const ws = new WebSocket("ws://" + location.host + "/ws");
  const status = document.getElementById("status");

  ws.onopen = () => {
    status.textContent = "● Live";
    status.className = "";
  };

  ws.onmessage = (evt) => {
    const data = JSON.parse(evt.data);
    if (data.error) return;

    // Total count
    document.getElementById("total-count").textContent =
      data.total_violations.toLocaleString();
    document.getElementById("updated").textContent =
      "Updated: " + new Date(data.timestamp + "Z").toLocaleTimeString();

    // Rule bars
    const byRule = data.by_rule;
    const maxVal = Math.max(1, ...Object.values(byRule));
    const barsDiv = document.getElementById("rule-bars");
    barsDiv.innerHTML = "";
    Object.keys(RULE_LABELS).forEach(rcode => {
      const count = byRule[rcode] || 0;
      const pct   = (count / maxVal * 100).toFixed(1);
      const label = RULE_LABELS[rcode];
      barsDiv.innerHTML += `
        <div class="rule-row">
          <span class="rule-id">${rcode}</span>
          <span class="rule-label">${label.split(" (")[0]}</span>
          <div class="bar-wrap"><div class="bar-fill" style="width:${pct}%"></div></div>
          <span class="rule-count">${count.toLocaleString()}</span>
        </div>`;
    });
  };

  ws.onerror = () => {
    status.textContent = "● Disconnected";
    status.className = "err";
  };

  ws.onclose = () => {
    status.textContent = "● Reconnecting…";
    status.className = "err";
    setTimeout(connectWS, 3000);
  };
}

// ── Poll recent violations every 5 seconds ────────────────────────────────────
async function pollRecent() {
  try {
    const res  = await fetch("/api/recent");
    const rows = await res.json();
    const tbody = document.getElementById("recent-tbody");
    if (!rows.length) {
      tbody.innerHTML = '<tr><td colspan="6" style="color:#555;text-align:center">No violations yet</td></tr>';
      return;
    }
    tbody.innerHTML = rows.map((r, i) => `
      <tr>
        <td style="color:#555">${i+1}</td>
        <td>${r.invoice_no || "—"}</td>
        <td>${r.stock_code || "—"}</td>
        <td><span class="badge">${r.rule_code}</span></td>
        <td style="color:#8891a5;font-size:0.78rem">${(r.rule_label||"").split(" (")[0]}</td>
        <td style="color:#555;font-size:0.78rem">${r.violation_ts ? r.violation_ts.replace("T"," ").slice(0,19) : "—"}</td>
      </tr>`).join("");
  } catch(e) {}
}

connectWS();
pollRecent();
setInterval(pollRecent, 5000);
</script>
</body>
</html>"""


@app.get("/", response_class=HTMLResponse)
def dashboard():
    return DASHBOARD_HTML