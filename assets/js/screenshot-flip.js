document.querySelectorAll('.screenshot-flip').forEach((group, groupIndex) => {
  const bar = group.querySelector('.screenshot-flip__bar');
  const list = bar?.querySelector('[role="tablist"]');
  const template = group.querySelector('.screenshot-flip__tab-template');
  const panels = [...group.querySelectorAll(':scope > .screenshot-flip__panels > .screenshot-flip__panel')];

  if (!bar || !list || !template || panels.length < 2) return;

  const baseId = group.id || `screenshot-flip-${groupIndex + 1}`;
  const tabs = panels.map((panel, i) => {
    const tab = template.content.firstElementChild.cloneNode(true);
    const labelEl = panel.querySelector('.screenshot-flip__label');
    const label = panel.dataset.label || labelEl?.textContent.trim() || `View ${i + 1}`;
    tab.textContent = label;
    tab.id = `${baseId}-tab-${i + 1}`;
    panel.id = `${baseId}-panel-${i + 1}`;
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

  select(0);
  bar.hidden = false;
});
