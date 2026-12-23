"""Web-Based HITL Review & Live Per-Lambda Progress Dashboard (Zero External Web Dependencies).

Runs locally inside the hardened container at http://127.0.0.1:8080 (zero extra pip/CVE
dependencies — uses Python stdlib http.server) AND shares the exact same API contract as
`lambdas.handlers.hitl_api_handler` for AWS Lambda / API Gateway deployment!

Features:
  - Live auto-refreshing Per-Lambda Progress Bars (polls `/api/progress` every 2s):
      1. Triage & Extract Lambda (with Dedup saved badge & docs/sec)
      2. OCR Lambda (Scanned PDFs queue)
      3. Classify Lambda (Single-Pass Bedrock + Entity Weight + Stage-0 saved)
      4. HITL Human Review Queue progress
      5. Export Final Excel Lambda status
  - Reviewer UX:
      * Priority ordering (lowest margin / highest uncertainty first)
      * Keyboard shortcuts: A=Approve suggestion, N=New Category, U=Unreadable, J/K=Next/Prev
      * Bulk-approve all pending items sharing the same candidate category
      * Extracted structured entities + Model vs Entity vs Weighted confidence bars
      * Raw JSON Sidecar viewer modal (`file_id`)
      * One-click "Export Final Approved Excel" (`remediation_manifest.xlsx`)
"""

from __future__ import annotations

import argparse
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, List, Optional
from urllib.parse import parse_qs, urlparse

from document_classification.classification.classifier_chain import load_catalog, resolve_target_path
from document_classification.ingestion.entity_extractor import flatten_leaf_taxonomy
from document_classification.pipeline.pipeline_ops import run_export_excel
from document_classification.storage.ledger import LedgerStore, SQLiteLedgerStore
from document_classification.storage.progress import LocalProgressEventStore, ProgressEventStore
from document_classification.storage.sidecar import LocalSidecarStore, SidecarStore, advance_sidecar_stage

_DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>document_classification — Live Progress & HITL Review</title>
  <style>
    :root { --bg:#0f172a; --card:#1e293b; --muted:#94a3b8; --text:#f1f5f9; --border:#334155; --green:#22c55e; --blue:#38bdf8; --amber:#f59e0b; --red:#ef4444; --purple:#a855f7; }
    * { box-sizing: border-box; }
    body { margin:0; font-family: system-ui, -apple-system, Segoe UI, Roboto, sans-serif; background:var(--bg); color:var(--text); }
    header { padding:16px 24px; border-bottom:1px solid var(--border); display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:12px; }
    header h1 { margin:0; font-size:18px; }
    .badge { font-size:12px; padding:4px 10px; border-radius:999px; background:#0ea5e922; color:var(--blue); border:1px solid #0ea5e955; }
    main { max-width:1280px; margin:0 auto; padding:20px 24px; display:grid; gap:20px; }
    .panel { background:var(--card); border:1px solid var(--border); border-radius:10px; padding:18px; }
    .panel h2 { margin:0 0 12px 0; font-size:15px; display:flex; justify-content:space-between; align-items:center; }
    .progress-grid { display:grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap:14px; }
    .p-card { background:#0f172a; border:1px solid var(--border); border-radius:8px; padding:12px; }
    .p-head { display:flex; justify-content:space-between; font-size:12px; color:var(--muted); margin-bottom:6px; }
    .p-val { font-size:18px; font-weight:700; margin-bottom:6px; }
    .bar { height:10px; background:#334155; border-radius:999px; overflow:hidden; }
    .fill { height:100%; transition: width 0.35s ease; }
    .kpis { display:flex; flex-wrap:wrap; gap:10px; margin-top:12px; font-size:12px; color:var(--muted); }
    .kpi { background:#0f172a; border:1px solid var(--border); padding:6px 10px; border-radius:6px; }
    .layout { display:grid; grid-template-columns: 360px 1fr; gap:16px; }
    @media (max-width: 900px) { .layout { grid-template-columns: 1fr; } }
    .queue-list { max-height:560px; overflow-y:auto; display:flex; flex-direction:column; gap:8px; }
    .q-item { background:#0f172a; border:1px solid var(--border); border-radius:8px; padding:10px; cursor:pointer; }
    .q-item.active { border-color:var(--blue); background:#172554; }
    .q-item.done { opacity:0.55; }
    .q-title { font-weight:600; font-size:13px; word-break:break-all; }
    .q-meta { font-size:11px; color:var(--muted); margin-top:4px; display:flex; justify-content:space-between; }
    .detail-box { background:#0f172a; border:1px solid var(--border); border-radius:8px; padding:16px; }
    .scores { display:grid; grid-template-columns: repeat(4, 1fr); gap:10px; margin:12px 0; }
    .score-pill { background:var(--card); border:1px solid var(--border); border-radius:6px; padding:8px; text-align:center; }
    .score-pill small { display:block; font-size:11px; color:var(--muted); }
    .score-pill strong { font-size:16px; }
    .entities { display:flex; flex-wrap:wrap; gap:6px; margin:10px 0; }
    .ent-tag { font-size:12px; background:#14532d66; border:1px solid #22c55e66; color:#bbf7d0; padding:3px 8px; border-radius:6px; }
    pre.snippet { background:#020617; border:1px solid var(--border); border-radius:6px; padding:12px; max-height:200px; overflow:auto; white-space:pre-wrap; font-size:12px; color:#cbd5e1; }
    .controls { display:flex; flex-wrap:wrap; gap:8px; margin-top:12px; align-items:center; }
    select, input { background:#1e293b; color:var(--text); border:1px solid var(--border); border-radius:6px; padding:8px 10px; font-size:13px; }
    button { border:none; border-radius:6px; padding:8px 14px; font-weight:600; cursor:pointer; font-size:13px; }
    .btn-green { background:var(--green); color:#052e16; }
    .btn-blue { background:var(--blue); color:#082f49; }
    .btn-amber { background:var(--amber); color:#451a03; }
    .btn-red { background:var(--red); color:#fff; }
    .btn-ghost { background:#334155; color:var(--text); }
    .shortcuts { font-size:11px; color:var(--muted); margin-top:10px; }
    #toast { position:fixed; bottom:18px; right:18px; background:#22c55e; color:#052e16; padding:10px 16px; border-radius:8px; font-weight:600; display:none; }
  </style>
</head>
<body>
<header>
  <div>
    <h1>document_classification — Live Pipeline Progress &amp; HITL Review</h1>
    <div style="font-size:12px;color:var(--muted);margin-top:4px;">Strict Single-Region UK/Ireland AWS Locality • Read-Only Source • Final Output: remediation_manifest.xlsx</div>
  </div>
  <div style="display:flex;gap:10px;align-items:center;">
    <span class="badge" id="run-badge">Run: loading...</span>
    <button class="btn-green" onclick="exportFinalExcel()">Export Final Approved Excel</button>
  </div>
</header>

<main>
  <!-- Live Overall + Per-Lambda Progress Bars -->
  <section class="panel">
    <h2>
      <span>Overall &amp; Per-Lambda Pipeline Progress</span>
      <span style="font-size:12px;color:var(--muted);" id="refresh-status">Auto-refresh: 2s</span>
    </h2>
    <div class="p-card" style="margin-bottom:14px;">
      <div class="p-head"><span><strong>Overall Pipeline Progress</strong> (<span id="overall-status">IDLE</span>)</span><span id="pct-overall">0%</span></div>
      <div class="p-val" id="val-overall">0 / 0 documents completed</div>
      <div class="bar" style="height:14px;"><div class="fill" id="bar-overall" style="width:0%;background:linear-gradient(90deg,var(--blue),var(--green));"></div></div>
    </div>
    <div class="progress-grid">
      <div class="p-card">
        <div class="p-head"><span>1. Triage &amp; Extract Lambda</span><span id="pct-triage">0%</span></div>
        <div class="p-val" id="val-triage">0 / 0</div>
        <div class="bar"><div class="fill" id="bar-triage" style="width:0%;background:var(--blue);"></div></div>
      </div>
      <div class="p-card">
        <div class="p-head"><span>2. OCR Lambda (Scanned PDFs)</span><span id="pct-ocr">0%</span></div>
        <div class="p-val" id="val-ocr">0 / 0</div>
        <div class="bar"><div class="fill" id="bar-ocr" style="width:0%;background:var(--purple);"></div></div>
      </div>
      <div class="p-card">
        <div class="p-head"><span>3. Classify Lambda (Bedrock + Entity)</span><span id="pct-classify">0%</span></div>
        <div class="p-val" id="val-classify">0 / 0</div>
        <div class="bar"><div class="fill" id="bar-classify" style="width:0%;background:var(--green);"></div></div>
      </div>
      <div class="p-card">
        <div class="p-head"><span>4. HITL Human Review</span><span id="pct-hitl">0%</span></div>
        <div class="p-val" id="val-hitl">0 / 0</div>
        <div class="bar"><div class="fill" id="bar-hitl" style="width:0%;background:var(--amber);"></div></div>
      </div>
      <div class="p-card">
        <div class="p-head"><span>5. Export Excel Lambda</span><span id="pct-export">0%</span></div>
        <div class="p-val" id="val-export">0 / 0</div>
        <div class="bar"><div class="fill" id="bar-export" style="width:0%;background:#14b8a6;"></div></div>
      </div>
    </div>
    <div class="kpis" id="kpi-row"></div>
  </section>

  <!-- HITL Review Workbench -->
  <section class="panel">
    <h2>
      <span>HITL Review Queue (Ambiguous &amp; New Category Candidates — Lowest Margin First)</span>
      <div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap;">
        <input id="queue-search" placeholder="Search filename or category..." oninput="resetAndLoadQueue()" style="width:200px;" />
        <select id="queue-action-filter" onchange="resetAndLoadQueue()">
          <option value="">All Pending Actions</option>
          <option value="REVIEW_AMBIGUOUS">REVIEW_AMBIGUOUS</option>
          <option value="NEW_CATEGORY_CANDIDATE">NEW_CATEGORY_CANDIDATE</option>
        </select>
        <input id="reviewer-name" value="ops_reviewer" placeholder="Reviewer ID" style="width:130px;" />
        <button class="btn-amber" onclick="bulkApproveSelectedCategory()">Bulk-Approve Same Candidate</button>
      </div>
    </h2>
    <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:10px;font-size:12px;color:var(--muted);">
      <span id="queue-page-info">Showing 0 items</span>
      <div style="display:flex;gap:6px;">
        <button class="btn-ghost" onclick="changeQueuePage(-1)">Prev Page</button>
        <button class="btn-ghost" onclick="changeQueuePage(1)">Next Page</button>
      </div>
    </div>
    <div class="layout">
      <div class="queue-list" id="queue-list">Loading queue...</div>
      <div class="detail-box" id="detail-box">Select a document from the HITL queue to review.</div>
    </div>
    <div class="shortcuts">Keyboard shortcuts: <strong>A</strong> = Approve Suggestion • <strong>N</strong> = New Category Candidate • <strong>U</strong> = Unreadable • <strong>J / K</strong> = Next / Previous</div>
  </section>
</main>
<div id="toast"></div>

<script>
let queueItems = [];
let selectedIdx = 0;
let leafRoutes = [];
let queueOffset = 0;
const queuePageSize = 50;
let queueTotal = 0;

function showToast(msg, isError=false) {
  const t = document.getElementById('toast');
  t.textContent = msg;
  t.style.background = isError ? '#ef4444' : '#22c55e';
  t.style.color = isError ? '#fff' : '#052e16';
  t.style.display = 'block';
  setTimeout(() => t.style.display = 'none', 3200);
}

function setBar(key, done, total) {
  const pct = total > 0 ? Math.min(100, Math.round((done / total) * 100)) : (done > 0 ? 100 : 0);
  document.getElementById('pct-' + key).textContent = pct + '%';
  document.getElementById('val-' + key).textContent = `${done} / ${total}`;
  document.getElementById('bar-' + key).style.width = pct + '%';
}

async function pollProgress() {
  try {
    const res = await fetch('/api/progress');
    const p = await res.json();
    document.getElementById('run-badge').textContent = `Run: ${p.run_id || 'idle'}`;
    const total = p.total_discovered || 0;
    const classifiable = Math.max(0, total - (p.dedup_saved_count || 0) - (p.unreadable_count || 0));
    const hitlTotal = p.hitl_total != null ? p.hitl_total : ((p.review_ambiguous_count || 0) + (p.new_category_count || 0));
    const overallDone = p.automated_completed_total != null ? p.automated_completed_total : (p.classified_count || 0);
    const overallPct = p.overall_pct != null ? Math.round(p.overall_pct) : (total > 0 ? Math.round((overallDone / total) * 100) : 0);

    document.getElementById('overall-status').textContent = p.status || 'IDLE';
    document.getElementById('pct-overall').textContent = overallPct + '%';
    document.getElementById('val-overall').textContent = `${overallDone} / ${total} documents completed`;
    document.getElementById('bar-overall').style.width = Math.min(100, overallPct) + '%';

    setBar('triage', p.triaged_count || 0, total);
    setBar('ocr', p.ocr_done_count || 0, p.ocr_queued_count || 0);
    setBar('classify', p.classified_count || 0, Math.max(p.classified_count || 0, classifiable));
    setBar('hitl', p.hitl_reviewed_count || 0, hitlTotal);
    setBar('export', p.exported_count || 0, total);

    document.getElementById('kpi-row').innerHTML = `
      <span class="kpi">Auto-Apply: <strong>${p.auto_apply_count || 0}</strong></span>
      <span class="kpi">Review Ambiguous: <strong>${p.review_ambiguous_count || 0}</strong></span>
      <span class="kpi">New Category: <strong>${p.new_category_count || 0}</strong></span>
      <span class="kpi">Unreadable: <strong>${p.unreadable_count || 0}</strong></span>
      <span class="kpi">Errors: <strong>${p.error_count || 0}</strong></span>
      <span class="kpi">SHA-256 Dedup Saved: <strong>${p.dedup_saved_count || 0}</strong></span>
      <span class="kpi">Stage-0 Rule Saved: <strong>${p.stage0_saved_count || 0}</strong></span>
    `;
  } catch (e) { console.error(e); }
}

function resetAndLoadQueue() {
  queueOffset = 0;
  selectedIdx = 0;
  loadMetaAndQueue();
}

function changeQueuePage(delta) {
  const next = queueOffset + delta * queuePageSize;
  if (next < 0 || (delta > 0 && next >= queueTotal)) return;
  queueOffset = next;
  selectedIdx = 0;
  loadMetaAndQueue();
}

async function loadMetaAndQueue() {
  if (!leafRoutes.length) {
    const mRes = await fetch('/api/taxonomy');
    const meta = await mRes.json();
    leafRoutes = meta.routes || [];
  }
  const qText = encodeURIComponent((document.getElementById('queue-search')?.value || '').trim());
  const actionF = encodeURIComponent(document.getElementById('queue-action-filter')?.value || '');
  const qRes = await fetch(`/api/queue?limit=${queuePageSize}&offset=${queueOffset}&q=${qText}&action=${actionF}`);
  const q = await qRes.json();
  queueItems = q.items || [];
  queueTotal = q.total_matched != null ? q.total_matched : queueItems.length;
  const startN = queueTotal > 0 ? queueOffset + 1 : 0;
  const endN = Math.min(queueTotal, queueOffset + queueItems.length);
  const infoEl = document.getElementById('queue-page-info');
  if (infoEl) infoEl.textContent = `Showing ${startN}-${endN} of ${queueTotal} matched items`;
  renderQueue();
  if (queueItems.length > 0) selectItem(Math.min(selectedIdx, queueItems.length - 1));
  else document.getElementById('detail-box').innerHTML = '<p style="color:#22c55e;">No matching pending HITL items. Click <strong>Export Final Approved Excel</strong> above when ready.</p>';
}

function renderQueue() {
  const el = document.getElementById('queue-list');
  if (!queueItems.length) { el.innerHTML = '<div style="color:var(--muted);">No items pending HITL review.</div>'; return; }
  el.innerHTML = queueItems.map((it, idx) => `
    <div class="q-item ${idx === selectedIdx ? 'active' : ''} ${it.hitl_status !== 'PENDING' ? 'done' : ''}" onclick="selectItem(${idx})">
      <div class="q-title">${it.file_name}</div>
      <div class="q-meta">
        <span>${it.assigned_category || it.action_code}</span>
        <span>${it.hitl_status} • w=${Number(it.weighted_confidence || 0).toFixed(2)}</span>
      </div>
    </div>
  `).join('');
}

async function selectItem(idx) {
  selectedIdx = idx;
  renderQueue();
  const it = queueItems[idx];
  if (!it) return;

  let sidecar = null;
  try {
    const sRes = await fetch('/api/sidecar/' + encodeURIComponent(it.file_id));
    if (sRes.ok) sidecar = await sRes.json();
  } catch (e) {}

  const snippet = (sidecar && sidecar.extraction && sidecar.extraction.snippet) || '(No snippet stored)';
  const entities = it.extracted_entities || {};
  const entHtml = Object.entries(entities).map(([k, v]) => `<span class="ent-tag">${k}: ${v}</span>`).join('') || '<span style="color:var(--muted);font-size:12px;">No structured entities extracted</span>';
  const options = leafRoutes.map(r => `<option value="${r}" ${r === it.assigned_category ? 'selected' : ''}>${r}</option>`).join('');

  document.getElementById('detail-box').innerHTML = `
    <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;">
      <div>
        <div style="font-size:16px;font-weight:700;">${it.file_name}</div>
        <div style="font-size:12px;color:var(--muted);">file_id: <code>${it.file_id}</code> • stage: <code>${it.stage}</code> • source: ${it.source_path}</div>
      </div>
      <button class="btn-ghost" onclick="toggleSidecar()">Inspect JSON Sidecar</button>
    </div>
    <div class="scores">
      <div class="score-pill"><small>Model Conf</small><strong>${Number(it.model_confidence || 0).toFixed(3)}</strong></div>
      <div class="score-pill"><small>Entity Score</small><strong>${Number(it.entity_match_score || 0).toFixed(3)}</strong></div>
      <div class="score-pill"><small>Weighted Conf</small><strong>${Number(it.weighted_confidence || 0).toFixed(3)}</strong></div>
      <div class="score-pill"><small>Runner-Up Margin</small><strong>${it.margin != null ? Number(it.margin).toFixed(3) : 'N/A'}</strong></div>
    </div>
    <div style="font-size:12px;color:var(--muted);margin-bottom:6px;">
      Candidate: <strong style="color:var(--text);">${it.assigned_category || 'N/A'}</strong> |
      Runner-up: <strong>${it.runner_up_category || 'N/A'}</strong> |
      Reasoning: ${it.reasoning || ''}
    </div>
    <div class="entities">${entHtml}</div>
    <pre class="snippet">${snippet.replace(/</g, '&lt;')}</pre>
    <pre class="snippet" id="raw-sidecar" style="display:none;max-height:260px;">${sidecar ? JSON.stringify(sidecar, null, 2).replace(/</g, '&lt;') : 'Sidecar unavailable'}</pre>
    <div class="controls">
      <select id="override-route">${options}</select>
      <input id="override-reason" placeholder="Optional override note" style="flex:1;min-width:160px;" />
      <button class="btn-green" onclick="submitReview('HITL_APPROVED')">Approve / Save (A)</button>
      <button class="btn-amber" onclick="submitReview('NEW_CATEGORY_CANDIDATE', '_new_category_candidate')">New Category (N)</button>
      <button class="btn-red" onclick="submitReview('UNREADABLE_SOURCE', '_unreadable')">Unreadable (U)</button>
    </div>
  `;
}

function toggleSidecar() {
  const el = document.getElementById('raw-sidecar');
  if (el) el.style.display = el.style.display === 'none' ? 'block' : 'none';
}

async function submitReview(actionCode, forcedRoute=null) {
  const it = queueItems[selectedIdx];
  if (!it) return;
  const route = forcedRoute || document.getElementById('override-route').value;
  const reviewer = document.getElementById('reviewer-name').value || 'ops_reviewer';
  const reason = document.getElementById('override-reason').value || '';
  const res = await fetch('/api/review', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({file_id: it.file_id, final_route: route, final_action_code: actionCode, reviewer, override_reason: reason})
  });
  if (res.ok) {
    showToast(`Saved ${it.file_name} -> ${route}`);
    await pollProgress();
    await loadMetaAndQueue();
  } else { showToast('Failed to save review', true); }
}

async function bulkApproveSelectedCategory() {
  const it = queueItems[selectedIdx];
  if (!it || !it.assigned_category) return;
  const matching = queueItems.filter(x => x.hitl_status === 'PENDING' && x.assigned_category === it.assigned_category);
  if (!matching.length) { showToast('No pending items match this candidate.'); return; }
  const reviewer = document.getElementById('reviewer-name').value || 'ops_reviewer';
  const res = await fetch('/api/review', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({
      file_ids: matching.map(x => x.file_id),
      final_route: it.assigned_category,
      final_action_code: 'HITL_APPROVED',
      reviewer,
      override_reason: `Bulk approved ${matching.length} items`
    })
  });
  if (res.ok) {
    showToast(`Bulk approved ${matching.length} items -> ${it.assigned_category}`);
    await pollProgress();
    await loadMetaAndQueue();
  }
}

async function exportFinalExcel() {
  const res = await fetch('/api/export', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: '{}' });
  const data = await res.json();
  if (res.ok) {
    showToast(`Exported ${data.total_exported} docs -> ${data.output_excel || data.output_csv}`);
    await pollProgress();
  } else { showToast('Export failed', true); }
}

document.addEventListener('keydown', (e) => {
  if (['INPUT', 'SELECT', 'TEXTAREA'].includes(document.activeElement.tagName)) return;
  const k = e.key.toLowerCase();
  if (k === 'j' && selectedIdx < queueItems.length - 1) selectItem(selectedIdx + 1);
  if (k === 'k' && selectedIdx > 0) selectItem(selectedIdx - 1);
  if (k === 'a') submitReview('HITL_APPROVED');
  if (k === 'n') submitReview('NEW_CATEGORY_CANDIDATE', '_new_category_candidate');
  if (k === 'u') submitReview('UNREADABLE_SOURCE', '_unreadable');
});

pollProgress();
loadMetaAndQueue();
setInterval(pollProgress, 2000);
</script>
</body>
</html>
"""


def create_hitl_server(
    *,
    catalog_path: str = "routing.catalog.yaml",
    work_dir: str = "./output/work",
    output_excel: str = "./output/remediation_manifest.xlsx",
    output_csv: str = "./output/remediation_manifest.csv",
    host: str = "127.0.0.1",
    port: int = 8080,
    ledger_store: Optional[LedgerStore] = None,
    sidecar_store: Optional[SidecarStore] = None,
    progress_store: Optional[ProgressEventStore] = None,
) -> ThreadingHTTPServer:
    catalog = load_catalog(catalog_path)
    taxonomy = catalog["taxonomy"]
    leaf_routes = sorted(flatten_leaf_taxonomy(taxonomy).keys())
    ledger = ledger_store or SQLiteLedgerStore(os.path.join(work_dir, "doc_ledger.db"))
    sidecars = sidecar_store or LocalSidecarStore(
        work_dir, compressed=bool(catalog.get("settings", {}).get("compress_sidecars", False))
    )
    progress = progress_store or LocalProgressEventStore(work_dir)

    class HITLRequestHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _send_json(self, code: int, payload: Any) -> None:
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _send_html(self, html_str: str) -> None:
            raw = html_str.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            path = parsed.path
            qs = parse_qs(parsed.query)

            if path in ("/", "/index.html"):
                self._send_html(_DASHBOARD_HTML)
                return
            if path == "/api/taxonomy":
                self._send_json(200, {"routes": leaf_routes})
                return
            if path == "/api/progress":
                qs_run = qs.get("run_id")
                run_id = (
                    (qs_run[0] if qs_run else None)
                    or progress.latest_run_id()
                    or ledger.get_latest_run_id()
                    or "default"
                )
                snap = progress.aggregate_progress(run_id)
                if snap.get("event_files_count", 0) > 0 or snap.get("total_discovered", 0) > 0:
                    self._send_json(200, snap)
                else:
                    self._send_json(200, ledger.get_run_progress(run_id))
                return
            if path == "/api/queue":
                limit = max(1, min(1000, int((qs.get("limit") or ["200"])[0])))
                offset = max(0, int((qs.get("offset") or ["0"])[0]))
                search_q = ((qs.get("q") or [""])[0]).strip().lower()
                action_filter = ((qs.get("action") or [""])[0]).strip()
                codes = (
                    [action_filter]
                    if action_filter in ("REVIEW_AMBIGUOUS", "NEW_CATEGORY_CANDIDATE")
                    else ["REVIEW_AMBIGUOUS", "NEW_CATEGORY_CANDIDATE"]
                )
                all_items = ledger.query_by_action_codes(codes, limit=max(5000, offset + limit))
                if search_q:
                    all_items = [
                        it
                        for it in all_items
                        if search_q in str(it.get("file_name") or "").lower()
                        or search_q in str(it.get("assigned_category") or "").lower()
                        or search_q in str(it.get("source_path") or "").lower()
                    ]
                page_items = all_items[offset : offset + limit]
                self._send_json(
                    200,
                    {
                        "count": len(page_items),
                        "total_matched": len(all_items),
                        "offset": offset,
                        "limit": limit,
                        "items": page_items,
                    },
                )
                return
            if path.startswith("/api/sidecar/"):
                fid = path[len("/api/sidecar/") :].strip("/")
                sc = sidecars.get(fid)
                if sc:
                    self._send_json(200, sc)
                else:
                    self._send_json(404, {"error": f"Sidecar '{fid}' not found"})
                return
            self._send_json(404, {"error": f"Not found: {path}"})

        def do_POST(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            path = parsed.path
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length > 0 else b"{}"
            body = json.loads(raw.decode("utf-8") or "{}")

            if path == "/api/review":
                file_ids: List[str] = body.get("file_ids") or (
                    [body["file_id"]] if body.get("file_id") else []
                )
                route = str(body.get("final_route") or "").strip()
                reviewer = str(body.get("reviewer") or "ops_reviewer").strip()
                reason = str(body.get("override_reason") or "").strip()
                action_code = str(body.get("final_action_code") or "HITL_APPROVED").strip()

                updated = []
                for fid in file_ids:
                    target = (
                        resolve_target_path(taxonomy, route.split("/"))
                        if route and not route.startswith("_")
                        else (
                            "N/A - UNREADABLE CONTENT"
                            if action_code == "UNREADABLE_SOURCE"
                            else "/archive/unclassified_review/"
                        )
                    )
                    rec = ledger.record_hitl_decision(
                        str(fid),
                        status="APPROVED" if action_code == "HITL_APPROVED" else action_code,
                        reviewer=reviewer,
                        final_route=route or "_unclassified",
                        final_target_path=target,
                        final_action_code=action_code,
                        override_reason=reason,
                    )
                    sc = sidecars.get(str(fid))
                    if sc:
                        sc["hitl"] = {
                            "status": "APPROVED" if action_code == "HITL_APPROVED" else action_code,
                            "reviewer": reviewer,
                            "override_route": route,
                            "override_target_path": target,
                            "override_reason": reason,
                        }
                        advance_sidecar_stage(sc, "HITL_APPROVED", note=f"by:{reviewer}")
                        sidecars.put(sc)
                    if rec:
                        updated.append(rec)
                if updated:
                    active_run = (
                        progress.latest_run_id()
                        or ledger.get_latest_run_id()
                        or "default"
                    )
                    progress.emit_event(
                        active_run,
                        "hitl_review",
                        {"hitl_reviewed_count": len(updated)},
                    )
                self._send_json(200, {"updated_count": len(updated), "items": updated})
                return

            if path == "/api/export":
                run_id = (
                    body.get("run_id")
                    or progress.latest_run_id()
                    or ledger.get_latest_run_id()
                    or "default"
                )
                res = run_export_excel(
                    run_id=run_id,
                    ledger_store=ledger,
                    progress_store=progress,
                    output_excel=output_excel,
                    output_csv=output_csv,
                    sample_csv=os.path.join(os.path.dirname(os.path.abspath(output_csv)), "verification_sample.csv"),
                )
                self._send_json(200, res)
                return

            self._send_json(404, {"error": f"Not found: {path}"})

    return ThreadingHTTPServer((host, port), HITLRequestHandler)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run local Web HITL & Live Progress Dashboard.")
    parser.add_argument("--catalog", default="routing.catalog.yaml")
    parser.add_argument("--work-dir", default="./output/work")
    parser.add_argument("--output-excel", default="./output/remediation_manifest.xlsx")
    parser.add_argument("--output-csv", default="./output/remediation_manifest.csv")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    args = parser.parse_args()

    server = create_hitl_server(
        catalog_path=args.catalog,
        work_dir=args.work_dir,
        output_excel=args.output_excel,
        output_csv=args.output_csv,
        host=args.host,
        port=args.port,
    )
    print(f"HITL Review & Live Per-Lambda Progress Dashboard running at http://{args.host}:{args.port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        server.shutdown()


if __name__ == "__main__":
    main()
