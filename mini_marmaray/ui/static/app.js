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
        <text x="12" y="22" fill="var(--muted)" font-size="11"
          font-weight="600">${typeLabel}</text>
        <text x="12" y="42" fill="var(--ink)" font-size="13"
          font-weight="700">${label}</text>
        <text x="12" y="62" fill="var(--brand-blue)" font-size="11">${subtitle}</text>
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
      '<text x="16" y="36" fill="var(--muted)" font-size="13">No Prometheus metrics data.</text>';
    return;
  }
  if (!rows.length) {
    chartEl.innerHTML =
      '<text x="16" y="36" fill="var(--muted)" font-size="13">' +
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
        `width="${barWidth}" height="${barHeight}" fill="var(--brand-sky)" rx="3" />`;
    }).join('');
  } else {
    const linePoints = points.map(point => `${point.x},${point.y}`).join(' ');
    shape = `<polyline fill="none" stroke="var(--brand-blue)" stroke-width="2" ` +
      `points="${linePoints}" />`;
    if (state.chartType === 'area') {
      const areaPoints =
        `${padding},${zeroY} ${linePoints} ` +
        `${points[points.length - 1].x},${zeroY}`;
      shape = `<polygon fill="var(--brand-aqua)" fill-opacity="0.24" ` +
        `points="${areaPoints}" />${shape}`;
    }
  }
  const dots = points.map(point =>
    `<circle cx="${point.x}" cy="${point.y}" r="3.5" fill="var(--brand-green)" />`
  ).join('');
  chartEl.innerHTML =
    `<line x1="${padding}" y1="${zeroY}" x2="${width - padding}" ` +
    `y2="${zeroY}" stroke="var(--line)" />${shape}${dots}`;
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

function renderCoverage() {
  const total = state.configs.length;
  const withSink = state.configs.filter(config => config.has_sink).length;
  const percent = total ? Math.round((withSink / total) * 100) : 0;
  document.getElementById('donut').style.setProperty('--pct', `${percent}%`);
  document.getElementById('donut-val').textContent = `${percent}%`;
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
  renderCoverage();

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
