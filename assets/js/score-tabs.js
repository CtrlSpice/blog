const EFFORT_ORDER = ['none', 'low', 'medium', 'high', 'xhigh', 'max'];

const MODEL_ICON_PREFIXES = [
  ['GPT-', 'openai'],
  ['DeepSeek', 'deepseek'],
  ['Qwen', 'qwen'],
  ['Claude', 'claude'],
  ['MiniMax', 'minimax'],
  ['Gemini', 'gemini'],
  ['Gemma', 'gemma'],
  ['GLM', 'zhipu'],
];

function iconSlugForModel(model) {
  for (const [prefix, slug] of MODEL_ICON_PREFIXES) {
    if (model.startsWith(prefix)) return slug;
  }
  return '';
}

function familySlugFromText(text) {
  if (!text) return '';
  const lower = text.toLowerCase();
  for (const [prefix, slug] of MODEL_ICON_PREFIXES) {
    if (lower.includes(prefix.toLowerCase())) return slug;
  }
  return '';
}

function sortEfforts(efforts) {
  return [...efforts].sort((a, b) => {
    const ia = EFFORT_ORDER.indexOf(a);
    const ib = EFFORT_ORDER.indexOf(b);
    if (ia === -1 && ib === -1) return a.localeCompare(b);
    if (ia === -1) return 1;
    if (ib === -1) return -1;
    return ia - ib;
  });
}

function parseDefaults(raw) {
  const map = new Map();
  if (!raw) return map;
  for (const item of raw.split(',')) {
    const [model, effort] = item.split(':').map((s) => s.trim());
    if (model && effort) map.set(model, effort);
  }
  return map;
}

function parseTokenCount(text) {
  const match = text.match(/([\d.,]+)\s*([kKmM]?)/);
  if (!match) return 0;
  const num = parseFloat(match[1].replace(/,/g, ''));
  if (!Number.isFinite(num)) return 0;
  return match[2].toLowerCase() === 'm' ? num * 1000 : num;
}

function createModelRow(model, trailingNode) {
  const row = document.createElement('div');
  row.className = 'score-tabs__model-row';

  const slug = iconSlugForModel(model);
  if (slug) {
    const icon = document.createElement('span');
    icon.className = `score-tabs__model-icon score-tabs__model-icon--${slug}`;
    icon.setAttribute('aria-hidden', 'true');
    row.append(icon);
  }

  const name = document.createElement('span');
  name.className = 'score-tabs__model-name';
  name.textContent = model;
  row.append(name);

  if (trailingNode) row.append(trailingNode);
  return row;
}

function createStaticLabel(model, effort) {
  const wrap = document.createElement('div');
  wrap.className = 'score-tabs__model-cell';

  const tag = document.createElement('span');
  tag.className = 'score-tabs__effort-tag';
  tag.textContent = effort;

  wrap.append(createModelRow(model, tag));
  return wrap;
}

function createEffortGroup(model, efforts, activeEffort, onSelect) {
  const group = document.createElement('div');
  group.className = 'score-tabs__effort-group';
  group.setAttribute('role', 'group');
  group.setAttribute('aria-label', `Reasoning effort for ${model}`);

  for (const effort of efforts) {
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.className = 'score-tabs__effort-btn';
    btn.dataset.model = model;
    btn.dataset.effort = effort;
    btn.setAttribute('aria-pressed', String(effort === activeEffort));
    btn.textContent = effort;
    btn.addEventListener('click', () => onSelect(model, effort));
    group.append(btn);
  }
  return group;
}

function createLegend(topLabel, bottomLabel, family = '') {
  const legend = document.createElement('div');
  legend.className = 'score-tabs__legend';
  if (family) legend.dataset.family = family;

  const makeItem = (kind, label) => {
    const item = document.createElement('span');
    item.className = 'score-tabs__legend-item';

    const swatch = document.createElement('span');
    swatch.className = `score-tabs__legend-swatch score-tabs__legend-swatch--${kind}`;
    swatch.setAttribute('aria-hidden', 'true');

    const text = document.createElement('span');
    text.textContent = label;

    item.append(swatch, text);
    return item;
  };

  const makeDotItem = (status, label) => {
    const item = document.createElement('span');
    item.className = 'score-tabs__legend-item';

    const dot = document.createElement('span');
    dot.className = `score-tabs__eval-dot score-tabs__eval-dot--${status}`;
    dot.setAttribute('aria-hidden', 'true');

    const text = document.createElement('span');
    text.textContent = label;

    item.append(dot, text);
    return item;
  };

  const makeSep = () => {
    const sep = document.createElement('span');
    sep.className = 'score-tabs__legend-sep';
    sep.setAttribute('aria-hidden', 'true');
    sep.textContent = '·';
    return sep;
  };

  const row1 = document.createElement('div');
  row1.className = 'score-tabs__legend-row';
  row1.append(
    makeItem('top', `${topLabel} (top)`),
    makeSep(),
    makeItem('bottom', `${bottomLabel} (bottom)`)
  );

  const row2 = document.createElement('div');
  row2.className = 'score-tabs__legend-row';
  row2.append(
    makeDotItem('ahead', '+5 pts or more'),
    makeSep(),
    makeDotItem('behind', '-5 pts or more')
  );

  legend.append(row1, row2);
  return legend;
}

function parsePercent(text) {
  if (!text.endsWith('%')) return NaN;
  const num = parseFloat(text.slice(0, -1));
  return Number.isFinite(num) ? num : NaN;
}

function buildStackedValueCell(topCell, bottomCell) {
  const topText = topCell.textContent.trim();
  const bottomText = bottomCell.textContent.trim();
  const topVal = parsePercent(topText);
  const bottomVal = parsePercent(bottomText);
  const delta = Number.isFinite(topVal) && Number.isFinite(bottomVal)
    ? Math.round((topVal - bottomVal) * 10) / 10
    : NaN;
  const status = Number.isFinite(delta)
    ? (delta >= 5 ? 'ahead' : delta <= -5 ? 'behind' : '')
    : '';

  const wrap = document.createElement('div');
  wrap.className = 'score-tabs__stack-vals';

  const top = document.createElement('span');
  top.className = 'score-tabs__val-top';

  const bottom = document.createElement('span');
  bottom.className = 'score-tabs__val-bottom';

  if (status) {
    const signed = `${delta > 0 ? '+' : ''}${delta.toFixed(1)}`;
    wrap.title = `${topText} vs ${bottomText} (${signed} percentage points)`;

    const dot = document.createElement('span');
    dot.className = `score-tabs__eval-dot score-tabs__eval-dot--${status}`;
    dot.setAttribute('aria-hidden', 'true');
    top.append(dot, topText);

    const deltaEl = document.createElement('span');
    deltaEl.className = `score-tabs__val-delta score-tabs__val-delta--${status}`;
    deltaEl.textContent = signed;
    bottom.append(deltaEl, ' ', `vs ${bottomText}`);
  } else {
    top.textContent = topText;
    bottom.textContent = `vs ${bottomText}`;
  }

  wrap.append(top, ' ', bottom);
  topCell.replaceChildren(wrap);
}

function buildStackedTokensCell(topCell, bottomCell) {
  const deltaNode = topCell.querySelector('em') || topCell.querySelector('code');
  const clonedDelta = deltaNode ? deltaNode.cloneNode(true) : null;
  if (deltaNode) deltaNode.remove();

  const odvText = topCell.textContent.trim();
  const grafanaText = bottomCell.textContent.trim();
  const odvNum = parseTokenCount(odvText);
  const grafanaNum = parseTokenCount(grafanaText);
  const maxVal = Math.max(odvNum, grafanaNum, 1);

  const wrap = document.createElement('div');
  wrap.className = 'score-tabs__tokens';

  const topLine = document.createElement('div');
  topLine.className = 'score-tabs__token-row';

  const topBar = document.createElement('span');
  topBar.className = 'score-tabs__token-bar score-tabs__token-bar--top';
  topBar.style.setProperty('--bar-ratio', (odvNum / maxVal).toFixed(4));
  topBar.setAttribute('aria-hidden', 'true');

  const topLabel = document.createElement('span');
  topLabel.className = 'score-tabs__token-label score-tabs__val-top';
  topLabel.append(odvText);
  if (clonedDelta) topLabel.append(' ', clonedDelta);

  topLine.append(topBar, ' ', topLabel);

  const bottomLine = document.createElement('div');
  bottomLine.className = 'score-tabs__token-row';

  const bottomBar = document.createElement('span');
  bottomBar.className = 'score-tabs__token-bar score-tabs__token-bar--bottom';
  bottomBar.style.setProperty('--bar-ratio', (grafanaNum / maxVal).toFixed(4));
  bottomBar.setAttribute('aria-hidden', 'true');

  const bottomLabel = document.createElement('span');
  bottomLabel.className = 'score-tabs__token-label score-tabs__val-bottom';
  bottomLabel.textContent = `vs ${grafanaText}`;

  bottomLine.append(bottomBar, ' ', bottomLabel);

  wrap.append(topLine, ' ', bottomLine);
  topCell.replaceChildren(wrap);
}

function mergePairedPanel(table, isEffortPair) {
  const tbody = table?.tBodies[0];
  if (!table || !tbody) return new Map();

  // Drop the Stack / Stack & model header (column 2) and left-align Tokens / trial header over the bars.
  const headRow = table.tHead?.rows[0];
  headRow?.cells[1]?.remove();
  const lastTh = headRow?.cells[headRow.cells.length - 1];
  if (lastTh) lastTh.style.textAlign = 'left';

  const rows = [...tbody.rows];
  const modelGroups = new Map();

  for (let i = 0; i + 1 < rows.length; i += 2) {
    const rowA = rows[i];
    const rowB = rows[i + 1];

    const lastIdx = rowA.cells.length - 1;
    for (let c = 2; c < lastIdx; c += 1) {
      buildStackedValueCell(rowA.cells[c], rowB.cells[c]);
    }
    buildStackedTokensCell(rowA.cells[lastIdx], rowB.cells[lastIdx]);

    // Remove the Stack cell from rowA and remove rowB completely.
    rowA.cells[1]?.remove();
    rowB.remove();

    if (isEffortPair) {
      const raw = rowA.cells[0]?.textContent.trim() || '';
      const at = raw.lastIndexOf('@');
      const model = at > 0 ? raw.slice(0, at) : raw;
      const effort = at > 0 ? raw.slice(at + 1) : '';
      if (!modelGroups.has(model)) modelGroups.set(model, []);
      modelGroups.get(model).push({ model, effort, rows: [rowA] });
    } else {
      const label = rowA.cells[0]?.textContent.trim() || '';
      const span = document.createElement('span');
      span.className = 'score-tabs__model-name';
      span.textContent = label;
      rowA.cells[0].replaceChildren(span);
    }
  }

  return modelGroups;
}

function initTableLayout(container, panels) {
  const isPaired = container.classList.contains('score-tabs--paired');
  const mode = container.dataset.effortMode || '';
  const topLabel = container.dataset.topLabel;
  const bottomLabel = container.dataset.bottomLabel;
  const pairedFamily = isPaired && mode !== 'pair'
    ? familySlugFromText(`${topLabel || ''} ${bottomLabel || ''}`)
    : '';

  if (isPaired && topLabel && bottomLabel) {
    const bar = container.querySelector('.score-tabs__bar');
    bar?.append(createLegend(topLabel, bottomLabel, pairedFamily));
  }

  const defaults = parseDefaults(container.dataset.effortDefaults);
  const selectedByModel = new Map();
  const panelRecords = [];

  for (const panel of panels) {
    const table = panel.querySelector('table');
    const tbody = table?.tBodies[0];
    if (!table || !tbody) continue;

    let modelGroups = new Map();

    if (isPaired) {
      modelGroups = mergePairedPanel(table, mode === 'pair');
      if (mode === 'pair') {
        tbody.replaceChildren();
        for (const items of modelGroups.values()) {
          for (const item of items) tbody.append(item.rows[0]);
        }
      } else if (pairedFamily) {
        for (const row of tbody.rows) row.dataset.family = pairedFamily;
      }
    } else if (mode === 'column') {
      const rows = [...tbody.rows];
      for (const row of rows) {
        const model = row.cells[0]?.textContent.trim() || '';
        const effort = row.cells[1]?.textContent.trim() || '';
        if (!modelGroups.has(model)) modelGroups.set(model, []);
        modelGroups.get(model).push({ model, effort, rows: [row] });
      }
      tbody.replaceChildren();
      for (const items of modelGroups.values()) {
        for (const item of items) tbody.append(item.rows[0]);
      }
    }

    for (const [model, items] of modelGroups) {
      if (!selectedByModel.has(model)) {
        const preferred = defaults.get(model);
        const validPreferred = items.some((it) => it.effort === preferred);
        selectedByModel.set(model, validPreferred ? preferred : items[0].effort);
      }
      const efforts = sortEfforts(items.map((it) => it.effort));
      const activeEffort = selectedByModel.get(model);
      const family = iconSlugForModel(model);

      for (const item of items) {
        const [row] = item.rows;
        if (family) row.dataset.family = family;
        if (mode === 'pair') {
          if (items.length === 1) {
            row.cells[0].replaceChildren(createStaticLabel(model, item.effort));
          } else {
            const cell = document.createElement('div');
            cell.className = 'score-tabs__model-cell score-tabs__model-cell--stacked';
            cell.append(
              createModelRow(model),
              createEffortGroup(model, efforts, activeEffort, (m, eff) => selectEffort(m, eff, panel))
            );
            row.cells[0].replaceChildren(cell);
          }
        } else if (mode === 'column') {
          row.cells[0].replaceChildren(createModelRow(model));
          if (items.length === 1) {
            const tag = document.createElement('span');
            tag.className = 'score-tabs__effort-tag';
            tag.textContent = item.effort;
            row.cells[1].replaceChildren(tag);
          } else {
            row.cells[1].replaceChildren(
              createEffortGroup(model, efforts, activeEffort, (m, eff) => selectEffort(m, eff, panel))
            );
          }
        }
      }
    }

    panelRecords.push({ panel, tbody, modelGroups });
  }

  function applyState(focusModel, focusPanel) {
    for (const { tbody, modelGroups } of panelRecords) {
      for (const [model, items] of modelGroups) {
        if (items.length <= 1) continue;
        const active = selectedByModel.get(model);
        for (const item of items) {
          const show = item.effort === active;
          for (const r of item.rows) r.hidden = !show;
          for (const btn of item.rows[0].querySelectorAll('.score-tabs__effort-btn')) {
            btn.setAttribute('aria-pressed', String(btn.dataset.effort === active));
          }
        }
      }

      for (const r of tbody.rows) r.classList.remove('is-group-end');
      const visible = [...tbody.rows].filter((r) => !r.hidden);
      if (visible.length > 0) {
        visible[visible.length - 1].classList.add('is-group-end');
      }
    }

    if (focusModel && focusPanel) {
      const targetEffort = selectedByModel.get(focusModel);
      const visibleBtn = [...focusPanel.querySelectorAll(`.score-tabs__effort-btn[data-model="${CSS.escape(focusModel)}"][data-effort="${CSS.escape(targetEffort)}"]`)]
        .find((btn) => !btn.closest('tr')?.hidden);
      visibleBtn?.focus({ preventScroll: true });
    }
  }

  function selectEffort(model, effort, sourcePanel) {
    selectedByModel.set(model, effort);
    applyState(model, sourcePanel);
  }

  applyState(null, null);
}

for (const group of document.querySelectorAll('.score-tabs')) {
  const bar = group.querySelector('.score-tabs__bar');
  const list = bar?.querySelector('[role="tablist"]');
  const template = group.querySelector('.score-tabs__tab-template');
  const panels = [...group.querySelectorAll(':scope > .score-tabs__panels > .score-tabs__panel')];

  if (!bar || !list || !template || panels.length === 0) continue;

  const tabs = panels.map((panel, i) => {
    const tab = template.content.firstElementChild.cloneNode(true);
    const heading = panel.querySelector('.score-tabs__heading');
    tab.textContent = heading ? heading.textContent.trim() : `View ${i + 1}`;
    tab.id = `${group.id}-tab-${i + 1}`;
    panel.id = `${group.id}-panel-${i + 1}`;
    tab.setAttribute('aria-controls', panel.id);
    panel.setAttribute('role', 'tabpanel');
    panel.setAttribute('aria-labelledby', tab.id);
    panel.tabIndex = 0;
    list.append(tab);
    return tab;
  });

  function select(index) {
    tabs.forEach((tab, i) => {
      const active = i === index;
      tab.setAttribute('aria-selected', String(active));
      tab.tabIndex = active ? 0 : -1;
      panels[i].hidden = !active;
    });
  }

  tabs.forEach((tab, i) => {
    tab.addEventListener('click', () => select(i));
    tab.addEventListener('keydown', (event) => {
      const next = {
        ArrowRight: (i + 1) % tabs.length,
        ArrowLeft: (i + tabs.length - 1) % tabs.length,
        Home: 0,
        End: tabs.length - 1,
      }[event.key];
      if (next === undefined) return;
      event.preventDefault();
      select(next);
      tabs[next].focus();
    });
  });

  initTableLayout(group, panels);
  select(0);
  bar.hidden = false;
}
