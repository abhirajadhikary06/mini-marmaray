"""FastAPI application for the local mini-marmaray Web UI."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

from mini_marmaray.cli import _build_pipeline
from mini_marmaray.config import load_pipeline_config
from mini_marmaray.ui.service import (
    build_dag,
    discover_configs,
    list_checkpoints,
    parse_prometheus_metrics,
    read_checkpoint,
    validate_config_file,
)


class DryRunRequest(BaseModel):
    path: str
    check_source: bool = False


_HTML = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>mini-marmaray Studio</title>
  <style>
    :root {
      --bg: #0b0f17;
      --panel: #111827;
      --panel-2: #0f172a;
      --border: #243044;
      --text: #e5e7eb;
      --muted: #94a3b8;
      --accent: #38bdf8;
      --accent-2: #22c55e;
      --warn: #f59e0b;
      --dlq: #f97316;
      --sink: #a855f7;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: ui-sans-serif, system-ui, -apple-system, sans-serif;
      background: var(--bg);
      color: var(--text);
      height: 100vh;
      display: flex;
      flex-direction: column;
      overflow: hidden;
    }
    header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      padding: 0.75rem 1.25rem;
      background: var(--panel);
      border-bottom: 1px solid var(--border);
      gap: 1rem;
    }
    .brand {
      display: flex;
      align-items: center;
      gap: 0.6rem;
      font-weight: 700;
      letter-spacing: 0.02em;
    }
    .dot { width: 9px; height: 9px; border-radius: 999px; background: var(--accent-2); }
    .kpis {
      display: grid;
      grid-template-columns: repeat(5, minmax(120px, 1fr));
      gap: 0.75rem;
      padding: 0.75rem 1.25rem;
      background: var(--panel-2);
      border-bottom: 1px solid var(--border);
    }
    .kpi {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 0.55rem 0.75rem;
    }
    .kpi-label {
      font-size: 0.72rem;
      color: var(--muted);
      text-transform: uppercase;
      letter-spacing: 0.05em;
    }
    .kpi-val { font-size: 1.25rem; font-weight: 700; margin-top: 0.15rem; }
    .shell {
      display: grid;
      grid-template-columns: 270px 1fr 340px;
      flex: 1;
      min-height: 0;
    }
    aside.sidebar {
      background: var(--panel);
      border-right: 1px solid var(--border);
      display: flex;
      flex-direction: column;
      min-height: 0;
    }
    .search-wrap { padding: 0.75rem; border-bottom: 1px solid var(--border); }
    .search-wrap input {
      width: 100%;
      background: var(--bg);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 0.45rem 0.6rem;
      font-size: 0.85rem;
    }
    .job-list {
      overflow-y: auto;
      padding: 0.5rem;
      display: flex;
      flex-direction: column;
      gap: 0.35rem;
    }
    .job-item {
      text-align: left;
      background: transparent;
      border: 1px solid transparent;
      border-radius: 7px;
      padding: 0.6rem 0.7rem;
      color: var(--text);
      cursor: pointer;
    }
    .job-item:hover { background: rgba(56, 189, 248, 0.08); border-color: var(--border); }
    .job-item.active { background: rgba(56, 189, 248, 0.14); border-color: var(--accent); }
    .job-title { font-weight: 600; font-size: 0.9rem; }
    .job-meta {
      font-size: 0.75rem;
      color: var(--muted);
      margin-top: 0.2rem;
      display: flex;
      gap: 0.4rem;
      flex-wrap: wrap;
    }
    .badge {
      background: rgba(148, 163, 184, 0.14);
      border: 1px solid var(--border);
      border-radius: 4px;
      padding: 0.05rem 0.35rem;
      font-size: 0.7rem;
    }
    main.workspace { display: flex; flex-direction: column; min-width: 0; min-height: 0; }
    .toolbar {
      display: flex;
      align-items: center;
      justify-content: space-between;
      padding: 0.55rem 1rem;
      border-bottom: 1px solid var(--border);
      background: var(--panel-2);
      gap: 0.5rem;
      flex-wrap: wrap;
    }
    .tabs { display: flex; gap: 0.35rem; }
    .tab, .btn {
      background: var(--panel);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 0.35rem 0.65rem;
      font-size: 0.8rem;
      cursor: pointer;
    }
    .tab.active { border-color: var(--accent); color: var(--accent); }
    .chart-type.active { border-color: var(--accent); color: var(--accent); }
    .btn:disabled { cursor: wait; opacity: 0.55; }
    .canvas-wrap {
      position: relative;
      flex: 1;
      min-height: 0;
      background: #070b12;
      overflow: hidden;
    }
    svg#dag-svg { width: 100%; height: 100%; cursor: grab; }
    svg#dag-svg.dragging { cursor: grabbing; }
    .node-box { fill: #111827; stroke: #334155; stroke-width: 1.5; }
    .node-box.selected { stroke: var(--accent); stroke-width: 2.5; }
    .node-type-source { stroke: #38bdf8; }
    .node-type-transform { stroke: #22c55e; }
    .node-type-dlq { stroke: var(--dlq); }
    .node-type-sink { stroke: var(--sink); }
    .node-type-checkpoint { stroke: var(--warn); }
    .edge-line { fill: none; stroke: #475569; stroke-width: 2; }
    .edge-line.checkpoint { stroke: #d97706; stroke-dasharray: 5 4; }
    .pane { display: none; flex: 1; overflow: auto; padding: 1rem; }
    .pane.active { display: block; }
    pre {
      margin: 0;
      background: #05080f;
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 0.9rem;
      font-size: 0.8rem;
      overflow: auto;
      color: #cbd5e1;
    }
    .metrics-toolbar {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 0.75rem;
      flex-wrap: wrap;
      margin-bottom: 0.75rem;
    }
    .metrics-controls { display: flex; align-items: center; gap: 0.35rem; }
    .metrics-filter {
      background: var(--panel);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 0.35rem 0.55rem;
      font-size: 0.8rem;
    }
    #metrics-chart {
      display: block;
      width: 100%;
      min-height: 190px;
      margin-bottom: 0.75rem;
      background: #05080f;
      border: 1px solid var(--border);
      border-radius: 8px;
    }
    .lag-pill {
      display: inline-block;
      border-radius: 999px;
      padding: 0.15rem 0.5rem;
      font-size: 0.72rem;
      font-weight: 600;
    }
    .lag-pill.ok { color: #86efac; background: rgba(34, 197, 94, 0.12); }
    .lag-pill.lagged { color: #fcd34d; background: rgba(245, 158, 11, 0.14); }
    .dry-run-status {
      padding: 0.6rem;
      border: 1px solid var(--border);
      border-radius: 6px;
      background: var(--panel-2);
    }
    .dry-run-status:empty { display: none; }
    .dry-run-details { margin-top: 0.35rem; line-height: 1.7; }
    .dry-run-details strong { color: var(--text); }
    table { width: 100%; border-collapse: collapse; font-size: 0.82rem; }
    th, td { border-bottom: 1px solid var(--border); padding: 0.5rem 0.6rem; text-align: left; }
    th { color: var(--muted); font-weight: 600; }
    aside.drawer {
      background: var(--panel);
      border-left: 1px solid var(--border);
      padding: 0.9rem;
      overflow-y: auto;
      display: flex;
      flex-direction: column;
      gap: 0.75rem;
    }
    .kv { font-size: 0.8rem; color: var(--muted); }
    .kv strong { color: var(--text); display: block; margin-top: 0.2rem; }
    .status-ok { color: var(--accent-2); font-weight: 600; }
    .status-err { color: #f87171; font-weight: 600; }
  </style>
</head>
<body>
  <header>
    <div class="brand"><span class="dot"></span>mini-marmaray Studio</div>
    <div style="display:flex;gap:0.5rem;align-items:center;">
      <span id="validation-pill" class="badge">validation: pending</span>
      <button class="btn" id="btn-refresh">Refresh</button>
    </div>
  </header>

  <section class="kpis">
    <div class="kpi">
      <div class="kpi-label">Pipelines</div>
      <div class="kpi-val" id="kpi-pipelines">0</div>
    </div>
    <div class="kpi">
      <div class="kpi-label">Transforms</div>
      <div class="kpi-val" id="kpi-transforms">0</div>
    </div>
    <div class="kpi">
      <div class="kpi-label">DLQ Enabled</div>
      <div class="kpi-val" id="kpi-dlq">0</div>
    </div>
    <div class="kpi">
      <div class="kpi-label">Lakehouse Sinks</div>
      <div class="kpi-val" id="kpi-sinks">0</div>
    </div>
    <div class="kpi">
      <div class="kpi-label">Latest CAS Version</div>
      <div class="kpi-val" id="kpi-cas">0</div>
    </div>
  </section>

  <div class="shell">
    <aside class="sidebar">
      <div class="search-wrap">
        <input id="search" type="search" placeholder="Filter by job_id, engine, file..." />
      </div>
      <div class="job-list" id="job-list"></div>
    </aside>

    <main class="workspace">
      <div class="toolbar">
        <div class="tabs">
          <button class="tab active" data-tab="dag">DAG Lineage</button>
          <button class="tab" data-tab="yaml">YAML</button>
          <button class="tab" data-tab="checkpoints">Checkpoints</button>
          <button class="tab" data-tab="metrics">Metrics</button>
        </div>
        <div style="display:flex;gap:0.35rem;">
          <button class="btn" id="btn-dry-run">Dry Run</button>
          <label style="font-size:0.78rem;color:var(--muted);">
            <input type="checkbox" id="chk-source" checked /> check source
          </label>
          <button class="btn" id="zoom-in">+</button>
          <button class="btn" id="zoom-out">-</button>
          <button class="btn" id="zoom-reset">Reset</button>
        </div>
      </div>

      <div class="canvas-wrap pane active" id="pane-dag" style="padding:0;">
        <svg id="dag-svg" viewBox="0 0 1200 520">
          <g id="dag-viewport"></g>
        </svg>
      </div>
      <div class="pane" id="pane-yaml"><pre id="yaml-view">Select a pipeline...</pre></div>
      <div class="pane" id="pane-checkpoints">
        <table>
          <thead>
            <tr>
              <th>Job ID</th>
              <th>Partition</th>
              <th>Offset</th>
              <th>CAS Version</th>
              <th>Lag</th>
            </tr>
          </thead>
          <tbody id="cp-tbody">
            <tr><td colspan="5">No checkpoints discovered</td></tr>
          </tbody>
        </table>
      </div>
      <div class="pane" id="pane-metrics">
        <div class="metrics-toolbar">
          <div class="metrics-controls" role="group" aria-label="Chart type">
            <button class="btn chart-type active" data-chart-type="area">Area</button>
            <button class="btn chart-type" data-chart-type="line">Line</button>
            <button class="btn chart-type" data-chart-type="bar">Bar</button>
          </div>
          <label class="metrics-controls">
            Metric group
            <select class="metrics-filter" id="metrics-filter">
              <option value="all">All</option>
              <option value="stage">marmaray_stage_*</option>
              <option value="partition">marmaray_partition_*</option>
            </select>
          </label>
        </div>
        <svg id="metrics-chart" viewBox="0 0 720 190" role="img"
          aria-label="Prometheus metrics chart" preserveAspectRatio="none"></svg>
        <pre id="metrics-view">Loading metrics...</pre>
      </div>
    </main>

    <aside class="drawer">
      <div style="font-weight:700;font-size:0.95rem;">Inspector</div>
      <div class="kv dry-run-status" id="dry-run-status" role="status" aria-live="polite"></div>
      <div class="kv">Selected Node<strong id="insp-title">None</strong></div>
      <div class="kv">Type<strong id="insp-type">-</strong></div>
      <div class="kv">Lineage / Predicate<strong id="insp-sub">-</strong></div>
      <div class="kv">Validation<strong id="insp-val">-</strong></div>
      <div>
        <div class="kpi-label" style="margin-bottom:0.35rem;">Node Metadata</div>
        <pre id="insp-meta">{}</pre>
      </div>
    </aside>
  </div>

  <script>
    const state = {
      configs: [],
      filtered: [],
      selectedFile: null,
      dag: null,
      selectedNodeId: null,
      checkpoints: [],
      metrics: null,
      metricsFilter: 'all',
      chartType: 'area',
      pan: { x: 40, y: 80, scale: 1 },
      drag: null,
    };

    const escapeHtml = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => ({
      '&': '&amp;',
      '<': '&lt;',
      '>': '&gt;',
      '"': '&quot;',
      "'": '&#39;',
    }[c]));

    function setTab(name) {
      document.querySelectorAll('.tab').forEach(b =>
        b.classList.toggle('active', b.dataset.tab === name)
      );
      document.querySelectorAll('.pane').forEach(p =>
        p.classList.toggle('active', p.id === `pane-${name}`)
      );
    }

    document.querySelectorAll('.tab').forEach(btn =>
      btn.addEventListener('click', () => setTab(btn.dataset.tab))
    );

    function renderSidebar() {
      const q = document.getElementById('search').value.trim().toLowerCase();
      state.filtered = state.configs.filter(c =>
        !q || [c.job_id, c.engine, c.file].some(v =>
          String(v || '').toLowerCase().includes(q)
        )
      );
      const list = document.getElementById('job-list');
      list.innerHTML = state.filtered.map(c => `
        <button class="job-item ${c.file === state.selectedFile ? 'active' : ''}"
          data-file="${escapeHtml(c.file)}">
          <div class="job-title">${escapeHtml(c.job_id)}</div>
          <div class="job-meta">
            <span class="badge">${escapeHtml(c.engine)}</span>
            <span class="badge">${c.transform_count} tx</span>
            ${c.has_dlq ? '<span class="badge">dlq</span>' : ''}
            ${c.has_sink ? '<span class="badge">sink</span>' : ''}
          </div>
        </button>
      `).join('') || '<div class="kv" style="padding:0.75rem;">No matching configs</div>';

      list.querySelectorAll('.job-item').forEach(el => {
        el.addEventListener('click', () => selectConfig(el.dataset.file));
      });
    }

    function applyTransform() {
      const g = document.getElementById('dag-viewport');
      g.setAttribute(
        'transform',
        `translate(${state.pan.x}, ${state.pan.y}) scale(${state.pan.scale})`
      );
    }

    function renderDag() {
      const g = document.getElementById('dag-viewport');
      const dag = state.dag;
      if (!dag || !dag.nodes) {
        g.innerHTML = '';
        return;
      }
      const spacingX = 230;
      const boxW = 185;
      const boxH = 78;
      const pos = {};
      dag.nodes.forEach((n, i) => {
        pos[n.id] = { x: i * spacingX, y: (i % 2 === 0 ? 0 : 28) };
      });

      const edgeSvg = (dag.edges || []).map(e => {
        const a = pos[e.source];
        const b = pos[e.target];
        if (!a || !b) return '';
        const x1 = a.x + boxW;
        const y1 = a.y + boxH / 2;
        const x2 = b.x;
        const y2 = b.y + boxH / 2;
        const mx = (x1 + x2) / 2;
        const edgeClass = e.kind === 'checkpoint' ? 'edge-line checkpoint' : 'edge-line';
        return (
          `<path class="${edgeClass}" d="M ${x1} ${y1} C ` +
          `${mx} ${y1}, ${mx} ${y2}, ${x2} ${y2}" />`
        );
      }).join('');

      const nodeSvg = dag.nodes.map(n => {
        const p = pos[n.id];
        const sel = n.id === state.selectedNodeId ? 'selected' : '';
        const typeLabel = escapeHtml(n.type.toUpperCase());
        const nodeType = escapeHtml(n.type);
        const nodeId = escapeHtml(n.id);
        const label = escapeHtml(n.label);
        const subtitle = escapeHtml((n.subtitle || '').slice(0, 26));
        return `
          <g class="dag-node" data-id="${nodeId}"
            transform="translate(${p.x}, ${p.y})" style="cursor:pointer;">
            <rect class="node-box node-type-${nodeType} ${sel}"
              width="${boxW}" height="${boxH}" rx="10" />
            <text x="12" y="22" fill="#94a3b8" font-size="11"
              font-weight="600">${typeLabel}</text>
            <text x="12" y="42" fill="#f8fafc" font-size="13"
              font-weight="700">${label}</text>
            <text x="12" y="62" fill="#7dd3fc" font-size="11">${subtitle}</text>
          </g>
        `;
      }).join('');

      g.innerHTML = edgeSvg + nodeSvg;
      applyTransform();

      g.querySelectorAll('.dag-node').forEach(el => {
        el.addEventListener('click', (ev) => {
          ev.stopPropagation();
          const node = dag.nodes.find(n => n.id === el.dataset.id);
          if (node) inspectNode(node);
        });
      });
    }

    function inspectNode(node) {
      state.selectedNodeId = node.id;
      document.getElementById('insp-title').textContent = node.label;
      document.getElementById('insp-type').textContent = node.type;
      document.getElementById('insp-sub').textContent = node.subtitle || '-';
      document.getElementById('insp-meta').textContent = JSON.stringify(
        node.metadata || {},
        null,
        2
      );
      renderDag();
    }

    function renderCheckpoints() {
      const tbody = document.getElementById('cp-tbody');
      const rows = [];
      state.checkpoints.forEach(checkpoint => {
        const offsets = checkpoint.offsets && typeof checkpoint.offsets === 'object'
          ? Object.entries(checkpoint.offsets)
          : [];
        const partitionCount = Number(checkpoint.partition_count ?? offsets.length);
        const partitions = offsets.length ? offsets : [['-', null]];
        partitions.forEach(([partition, offset]) => {
          const lagged = partitionCount === 0 || Number(offset) === 0;
          const lagClass = lagged ? 'lagged' : 'ok';
          const lagText = lagged ? 'lagged' : 'ok';
          rows.push(`
            <tr>
              <td>${escapeHtml(checkpoint.job_id)}</td>
              <td>${escapeHtml(partition)}</td>
              <td>${offset === null ? '-' : escapeHtml(offset)}</td>
              <td><span class="badge">CAS v${escapeHtml(checkpoint.version)}</span></td>
              <td><span class="lag-pill ${lagClass}">${lagText}</span></td>
            </tr>
          `);
        });
      });
      tbody.innerHTML = rows.join('') ||
        '<tr><td colspan="5">No checkpoints discovered</td></tr>';
    }

    function renderMetricsExplorer(metricsPayload) {
      const rawEl = document.getElementById('metrics-view');
      rawEl.textContent = metricsPayload?.raw || 'No Prometheus metrics snapshot found.';
      document.querySelectorAll('.chart-type').forEach(button => {
        button.classList.toggle('active', button.dataset.chartType === state.chartType);
      });
      renderMetricsChart(metricsPayload);
    }

    function renderMetricsChart(metricsPayload) {
      const chartEl = document.getElementById('metrics-chart');
      const series = metricsPayload?.series || {};
      const mode = state.metricsFilter || 'all';
      const stage = Array.isArray(series.stage) ? series.stage : [];
      const partition = Array.isArray(series.partition) ? series.partition : [];
      const rows = [
        ...(mode === 'partition' ? [] : stage),
        ...(mode === 'stage' ? [] : partition),
      ];

      if (!metricsPayload?.has_data) {
        chartEl.innerHTML =
          '<text x="16" y="36" fill="#94a3b8" font-size="13">No Prometheus metrics data.</text>';
        return;
      }
      if (!rows.length) {
        chartEl.innerHTML =
          '<text x="16" y="36" fill="#94a3b8" font-size="13">' +
          'No stage/partition series to chart.</text>';
        return;
      }

      const width = 720;
      const height = 190;
      const padding = 28;
      const values = rows.map(row => {
        const value = Number(row.value);
        return Number.isFinite(value) ? value : 0;
      });
      const minValue = values.reduce((minimum, value) => Math.min(minimum, value), 0);
      const maxValue = values.reduce((maximum, value) => Math.max(maximum, value), 0);
      const valueRange = maxValue - minValue || 1;
      const plotHeight = height - padding * 2;
      const zeroY = height - padding - ((0 - minValue) / valueRange) * plotHeight;
      const step = (width - padding * 2) / Math.max(rows.length - 1, 1);
      const points = rows.map((row, index) => {
        const x = padding + index * step;
        const y = height - padding - ((values[index] - minValue) / valueRange) * plotHeight;
        return { x, y };
      });

      let shape = '';
      if (state.chartType === 'bar') {
        const barWidth = Math.max(
          2,
          Math.min(36, (width - padding * 2) / rows.length - 6)
        );
        shape = points.map(point => {
          const y = Math.min(point.y, zeroY);
          const barHeight = Math.abs(zeroY - point.y);
          return `<rect x="${point.x - barWidth / 2}" y="${y}" ` +
            `width="${barWidth}" height="${barHeight}" fill="#38bdf8" rx="3" />`;
        }).join('');
      } else {
        const linePoints = points.map(point => `${point.x},${point.y}`).join(' ');
        shape = `<polyline fill="none" stroke="#38bdf8" stroke-width="2" ` +
          `points="${linePoints}" />`;
        if (state.chartType === 'area') {
          const areaPoints =
            `${padding},${zeroY} ${linePoints} ` +
            `${points[points.length - 1].x},${zeroY}`;
          shape = `<polygon fill="rgba(56,189,248,0.22)" ` +
            `points="${areaPoints}" />${shape}`;
        }
      }
      const dots = points.map(point =>
        `<circle cx="${point.x}" cy="${point.y}" r="3.5" fill="#22c55e" />`
      ).join('');
      chartEl.innerHTML =
        `<line x1="${padding}" y1="${zeroY}" x2="${width - padding}" ` +
        `y2="${zeroY}" stroke="#334155" />${shape}${dots}`;
    }

    async function runDryRun() {
      const statusEl = document.getElementById('dry-run-status');
      const button = document.getElementById('btn-dry-run');
      if (!state.selectedFile) {
        statusEl.innerHTML =
          '<span class="status-err">Select a pipeline before running a dry run.</span>';
        return;
      }

      statusEl.textContent = 'Running dry-run check...';
      button.disabled = true;
      try {
        const response = await fetch('/api/dry-run', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            path: state.selectedFile,
            check_source: document.getElementById('chk-source').checked,
          }),
        });
        const data = await response.json();
        if (!response.ok) {
          statusEl.innerHTML =
            `<span class="status-err">${escapeHtml(data.detail || 'Dry-run failed')}</span>`;
          return;
        }
        const sourceExists = data.source_exists === null
          ? 'not checked'
          : String(data.source_exists);
        statusEl.innerHTML =
          '<span class="status-ok">DRY-RUN OK</span>' +
          '<div class="dry-run-details">' +
          `Sink writes: <strong>${escapeHtml(data.sink_writes_performed)}</strong><br>` +
          `Checkpoint mutated: <strong>${escapeHtml(data.checkpoint_mutated)}</strong><br>` +
          `Transforms: <strong>${escapeHtml(data.transform_count)}</strong><br>` +
          `Source exists: <strong>${escapeHtml(sourceExists)}</strong>` +
          '</div>';
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        statusEl.innerHTML =
          `<span class="status-err">Dry-run request failed: ${escapeHtml(message)}</span>`;
      } finally {
        button.disabled = false;
      }
    }

    async function selectConfig(file) {
      state.selectedFile = file;
      state.selectedNodeId = null;
      renderSidebar();

      const [dagRes, valRes] = await Promise.all([
        fetch(`/api/dag?path=${encodeURIComponent(file)}`),
        fetch(`/api/validate?path=${encodeURIComponent(file)}`),
      ]);
      const pill = document.getElementById('validation-pill');
      const inspVal = document.getElementById('insp-val');

      if (valRes.ok) {
        const v = await valRes.json();
        pill.textContent = `validation: ${v.valid ? 'valid' : 'invalid'}`;
        pill.className = 'badge status-ok';
        inspVal.textContent = 'VALID';
        inspVal.className = 'status-ok';
      } else {
        pill.textContent = 'validation: error';
        pill.className = 'badge status-err';
        inspVal.textContent = 'ERROR';
        inspVal.className = 'status-err';
      }

      if (dagRes.ok) {
        state.dag = await dagRes.json();
        document.getElementById('yaml-view').textContent = state.dag.raw_yaml || '';
        renderDag();
        if (state.dag.nodes && state.dag.nodes.length) inspectNode(state.dag.nodes[0]);
      }
    }

    async function refreshAll() {
      const [cfgRes, cpRes, mRes] = await Promise.all([
        fetch('/api/configs'),
        fetch('/api/checkpoints/all'),
        fetch('/api/metrics'),
      ]);
      state.configs = cfgRes.ok ? await cfgRes.json() : [];
      const cpData = cpRes.ok ? await cpRes.json() : { checkpoints: [] };
      state.checkpoints = cpData.checkpoints || [];
      const mData = mRes.ok ? await mRes.json() : { raw: '' };
      state.metrics = mData;

      document.getElementById('kpi-pipelines').textContent = state.configs.length;
      document.getElementById('kpi-transforms').textContent =
        state.configs.reduce((acc, c) => acc + (c.transform_count || 0), 0);
      document.getElementById('kpi-dlq').textContent =
        state.configs.filter(c => c.has_dlq).length;
      document.getElementById('kpi-sinks').textContent =
        state.configs.filter(c => c.has_sink).length;
      const maxVer = state.checkpoints.reduce((m, c) => Math.max(m, c.version || 0), 0);
      document.getElementById('kpi-cas').textContent = maxVer;

      renderCheckpoints();
      renderMetricsExplorer(mData);

      renderSidebar();
      if (state.configs.length) {
        const target = state.configs.some(c => c.file === state.selectedFile)
          ? state.selectedFile
          : state.configs[0].file;
        await selectConfig(target);
      }
    }

    const svgEl = document.getElementById('dag-svg');
    svgEl.addEventListener('mousedown', (e) => {
      if (e.target.closest('.dag-node')) return;
      state.drag = { x: e.clientX - state.pan.x, y: e.clientY - state.pan.y };
      svgEl.classList.add('dragging');
    });
    window.addEventListener('mousemove', (e) => {
      if (!state.drag) return;
      state.pan.x = e.clientX - state.drag.x;
      state.pan.y = e.clientY - state.drag.y;
      applyTransform();
    });
    window.addEventListener('mouseup', () => {
      state.drag = null;
      svgEl.classList.remove('dragging');
    });
    document.getElementById('zoom-in').addEventListener('click', () => {
      state.pan.scale = Math.min(2.2, state.pan.scale + 0.15);
      applyTransform();
    });
    document.getElementById('zoom-out').addEventListener('click', () => {
      state.pan.scale = Math.max(0.5, state.pan.scale - 0.15);
      applyTransform();
    });
    document.getElementById('zoom-reset').addEventListener('click', () => {
      state.pan = { x: 40, y: 80, scale: 1 };
      applyTransform();
    });
    document.getElementById('search').addEventListener('input', renderSidebar);
    document.getElementById('btn-refresh').addEventListener('click', refreshAll);
    document.getElementById('btn-dry-run').addEventListener('click', runDryRun);
    document.querySelectorAll('.chart-type').forEach(button => {
      button.addEventListener('click', () => {
        state.chartType = button.dataset.chartType;
        renderMetricsExplorer(state.metrics);
      });
    });
    document.getElementById('metrics-filter').addEventListener('change', event => {
      state.metricsFilter = event.target.value;
      renderMetricsExplorer(state.metrics);
    });

    refreshAll();
  </script>
</body>
</html>
"""


def _resolve_config_path(config_dir: Path, raw_path: str) -> Path:
    target = Path(raw_path)
    resolved = target if target.is_absolute() else (config_dir / target)
    resolved_abs = resolved.resolve()
    config_root = config_dir.resolve()
    if (
        not target.is_absolute()
        and config_root not in resolved_abs.parents
        and resolved_abs != config_root
    ):
        raise HTTPException(status_code=400, detail="Config path escapes config_dir")
    if not resolved_abs.exists():
        raise HTTPException(status_code=404, detail=f"Config file not found: {raw_path}")
    return resolved_abs


def _collect_metrics_text(checkpoint_dir: Path) -> str:
    """Gather Prometheus metrics from checkpoint sidecar files if present."""
    if not checkpoint_dir.exists():
        return ""
    chunks: list[str] = []
    for candidate in sorted(checkpoint_dir.rglob("*.prom")):
        try:
            chunks.append(candidate.read_text(encoding="utf-8"))
        except OSError:
            continue
    if chunks:
        return "\n".join(chunks)

    for candidate in sorted(checkpoint_dir.rglob("*.json")):
        try:
            data = json.loads(candidate.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if isinstance(data, dict) and isinstance(data.get("prometheus_metrics"), str):
            chunks.append(data["prometheus_metrics"])
    return "\n".join(chunks)


def create_app(
    *,
    config_dir: Path = Path("examples"),
    checkpoint_dir: Path = Path(".marmaray/checkpoints"),
) -> FastAPI:
    app = FastAPI(title="mini-marmaray Local UI", version="0.1.3")

    @app.get("/", response_class=HTMLResponse)
    def index() -> str:
        return _HTML

    @app.get("/api/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/api/configs")
    def list_configs() -> list[dict[str, object]]:
        try:
            items = discover_configs(config_dir)
        except (FileNotFoundError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return [
            {
                "file": c.file,
                "job_id": c.job_id,
                "engine": c.engine,
                "transform_count": c.transform_count,
                "has_dlq": c.has_dlq,
                "has_sink": c.has_sink,
                "checkpoint_dir": c.checkpoint_dir,
            }
            for c in items
        ]

    @app.get("/api/validate")
    def validate(path: str = Query(..., min_length=1)) -> dict[str, object]:
        target = _resolve_config_path(config_dir, path)
        try:
            return validate_config_file(target)
        except (FileNotFoundError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/api/dag")
    def dag(path: str = Query(..., min_length=1)) -> dict[str, Any]:
        target = _resolve_config_path(config_dir, path)
        try:
            return build_dag(target)
        except (FileNotFoundError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/api/checkpoints")
    def checkpoints(job_id: str = Query(..., min_length=1)) -> dict[str, object]:
        return read_checkpoint(checkpoint_dir, job_id)

    @app.get("/api/checkpoints/all")
    def checkpoints_all() -> dict[str, object]:
        items = list_checkpoints(checkpoint_dir)
        return {"count": len(items), "checkpoints": items}

    @app.get("/api/metrics")
    def metrics() -> dict[str, Any]:
        raw_text = _collect_metrics_text(checkpoint_dir)
        parsed = parse_prometheus_metrics(raw_text)
        return {
            "raw": raw_text,
            "series": parsed,
            "has_data": bool(raw_text.strip()),
        }

    @app.post("/api/dry-run")
    def dry_run(payload: DryRunRequest) -> dict[str, Any]:
        target = _resolve_config_path(config_dir, payload.path)
        try:
            cfg = load_pipeline_config(target)
            pipeline = _build_pipeline(cfg)
        except (FileNotFoundError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        source_exists: bool | None = None
        if payload.check_source and cfg.source is not None:
            source_exists = Path(cfg.source.path).exists()

        return {
            "dry_run": True,
            "sink_writes_performed": False,
            "checkpoint_mutated": False,
            "job_id": cfg.job_id,
            "engine": cfg.engine,
            "transform_count": len(pipeline._transforms),
            "has_dlq": pipeline._dlq_policy is not None,
            "has_sink": pipeline._lakehouse_sink is not None,
            "source_exists": source_exists,
        }

    return app
