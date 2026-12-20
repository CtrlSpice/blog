const IMAGE_LINK_RE = /\.(webp|png|jpe?g|gif|avif)$/i;
const DRAG_THRESHOLD_PX = 5;
const SVG_NS = 'http://www.w3.org/2000/svg';

function createIcon(paths, className) {
  const svg = document.createElementNS(SVG_NS, 'svg');
  svg.setAttribute('viewBox', '0 0 24 24');
  svg.setAttribute('width', '20');
  svg.setAttribute('height', '20');
  svg.setAttribute('fill', 'none');
  svg.setAttribute('stroke', 'currentColor');
  svg.setAttribute('stroke-width', '1.8');
  svg.setAttribute('stroke-linecap', 'round');
  svg.setAttribute('stroke-linejoin', 'round');
  svg.setAttribute('aria-hidden', 'true');
  if (className) svg.setAttribute('class', className);

  for (const d of paths) {
    const path = document.createElementNS(SVG_NS, 'path');
    path.setAttribute('d', d);
    svg.append(path);
  }
  return svg;
}

function getCaptionText(figure) {
  const figcaption = figure?.querySelector('figcaption');
  if (!figcaption) return '';
  const title = figcaption.querySelector('.spotlight-tile__title')?.textContent.trim();
  const body = figcaption.querySelector('.spotlight-tile__caption')?.textContent.trim();
  if (title && body) return `${title}: ${body}`;
  return figcaption.textContent.replace(/\s+/g, ' ').trim();
}

function isLightboxLink(link) {
  if (!link || !link.querySelector('img')) return false;
  try {
    const url = new URL(link.getAttribute('href') || '', window.location.href);
    return IMAGE_LINK_RE.test(url.pathname);
  } catch {
    return false;
  }
}

function createLightbox() {
  const dialog = document.createElement('dialog');
  dialog.className = 'screenshot-lightbox';
  dialog.setAttribute('aria-label', 'Expanded screenshot');
  dialog.dataset.zoom = 'fit';

  const toolbar = document.createElement('div');
  toolbar.className = 'screenshot-lightbox__toolbar';

  const zoomBtn = document.createElement('button');
  zoomBtn.type = 'button';
  zoomBtn.className = 'screenshot-lightbox__btn screenshot-lightbox__zoom';
  zoomBtn.setAttribute('aria-pressed', 'false');
  zoomBtn.setAttribute('aria-label', 'Actual size');
  zoomBtn.title = 'Actual size';
  zoomBtn.append(
    createIcon(
      ['M11 19a8 8 0 1 0 0-16 8 8 0 0 0 0 16Z', 'm21 21-4.3-4.3', 'M11 8v6', 'M8 11h6'],
      'screenshot-lightbox__icon--zoom-in'
    ),
    createIcon(
      ['M11 19a8 8 0 1 0 0-16 8 8 0 0 0 0 16Z', 'm21 21-4.3-4.3', 'M8 11h6'],
      'screenshot-lightbox__icon--zoom-out'
    )
  );

  const closeBtn = document.createElement('button');
  closeBtn.type = 'button';
  closeBtn.className = 'screenshot-lightbox__btn screenshot-lightbox__close';
  closeBtn.setAttribute('aria-label', 'Close');
  closeBtn.title = 'Close';
  closeBtn.append(createIcon(['M18 6 6 18', 'M6 6l12 12']));

  toolbar.append(zoomBtn, closeBtn);

  const stage = document.createElement('div');
  stage.className = 'screenshot-lightbox__stage';

  const img = document.createElement('img');
  img.className = 'screenshot-lightbox__img';
  img.alt = '';
  img.draggable = false;

  stage.append(img);

  const caption = document.createElement('p');
  caption.className = 'screenshot-lightbox__caption';
  caption.hidden = true;

  dialog.append(toolbar, stage, caption);
  document.body.append(dialog);

  let activeTrigger = null;
  let pendingScroll = null;
  let dragState = null;
  let suppressClick = false;
  let suppressTimer = null;

  function scrollToFraction(rx, ry) {
    const targetLeft = rx * img.offsetWidth - stage.clientWidth / 2;
    const targetTop = ry * img.offsetHeight - stage.clientHeight / 2;
    stage.scrollLeft = Math.max(0, targetLeft);
    stage.scrollTop = Math.max(0, targetTop);
  }

  function setZoom(mode, anchor = { rx: 0.5, ry: 0.5 }) {
    const isActual = mode === 'actual';
    dialog.dataset.zoom = isActual ? 'actual' : 'fit';
    zoomBtn.setAttribute('aria-pressed', String(isActual));
    const label = isActual ? 'Fit to screen' : 'Actual size';
    zoomBtn.setAttribute('aria-label', label);
    zoomBtn.title = label;

    if (isActual) {
      if (img.complete && img.naturalWidth > 0) {
        pendingScroll = null;
        scrollToFraction(anchor.rx, anchor.ry);
      } else {
        pendingScroll = anchor;
      }
    } else {
      pendingScroll = null;
      stage.scrollLeft = 0;
      stage.scrollTop = 0;
    }
  }

  function toggleZoom(anchor) {
    setZoom(dialog.dataset.zoom === 'actual' ? 'fit' : 'actual', anchor);
  }

  img.addEventListener('load', () => {
    if (dialog.open && dialog.dataset.zoom === 'actual' && pendingScroll) {
      const anchor = pendingScroll;
      pendingScroll = null;
      scrollToFraction(anchor.rx, anchor.ry);
    }
  });

  zoomBtn.addEventListener('click', () => {
    toggleZoom({ rx: 0.5, ry: 0.5 });
  });

  closeBtn.addEventListener('click', () => {
    dialog.close();
  });

  stage.addEventListener('pointerdown', (event) => {
    if (dialog.dataset.zoom !== 'actual') return;
    if (event.pointerType !== 'mouse' || event.button !== 0) return;
    if (event.target !== img && event.target !== stage) return;

    event.preventDefault();
    dragState = {
      pointerId: event.pointerId,
      startX: event.clientX,
      startY: event.clientY,
      startScrollLeft: stage.scrollLeft,
      startScrollTop: stage.scrollTop,
      moved: false,
    };
  });

  window.addEventListener('pointermove', (event) => {
    if (!dragState || event.pointerId !== dragState.pointerId) return;
    const dx = event.clientX - dragState.startX;
    const dy = event.clientY - dragState.startY;
    if (!dragState.moved && Math.hypot(dx, dy) <= DRAG_THRESHOLD_PX) return;

    dragState.moved = true;
    dialog.dataset.dragging = 'true';
    stage.scrollLeft = dragState.startScrollLeft - dx;
    stage.scrollTop = dragState.startScrollTop - dy;
  });

  function endDrag(event) {
    if (!dragState || (event && event.pointerId !== dragState.pointerId)) return;
    if (dragState.moved) {
      suppressClick = true;
      clearTimeout(suppressTimer);
      suppressTimer = setTimeout(() => {
        suppressClick = false;
        suppressTimer = null;
      }, 0);
    }
    dragState = null;
    delete dialog.dataset.dragging;
  }

  window.addEventListener('pointerup', endDrag);
  window.addEventListener('pointercancel', endDrag);

  dialog.addEventListener('click', (event) => {
    if (suppressClick) {
      suppressClick = false;
      return;
    }

    if (event.target === img) {
      if (dialog.dataset.zoom === 'fit') {
        const rect = img.getBoundingClientRect();
        const rx = rect.width > 0 ? Math.min(1, Math.max(0, (event.clientX - rect.left) / rect.width)) : 0.5;
        const ry = rect.height > 0 ? Math.min(1, Math.max(0, (event.clientY - rect.top) / rect.height)) : 0.5;
        setZoom('actual', { rx, ry });
      } else {
        setZoom('fit');
      }
      return;
    }

    if (event.target === stage || event.target === dialog) {
      dialog.close();
    }
  });

  dialog.addEventListener('close', () => {
    const trigger = activeTrigger;
    activeTrigger = null;
    dragState = null;
    suppressClick = false;
    clearTimeout(suppressTimer);
    suppressTimer = null;
    delete dialog.dataset.dragging;
    setZoom('fit');
    img.removeAttribute('src');
    img.alt = '';
    caption.textContent = '';
    caption.hidden = true;
    trigger?.focus({ preventScroll: true });
  });

  return {
    open(link) {
      const sourceImg = link.querySelector('img');
      if (!sourceImg) return;

      activeTrigger = link;
      setZoom('fit');
      img.alt = sourceImg.getAttribute('alt') || '';
      img.src = link.href;

      const text = getCaptionText(link.closest('figure'));
      caption.textContent = text;
      caption.hidden = !text;

      dialog.showModal();
    },
  };
}

const content = document.querySelector('.post-content');
if (content) {
  let lightbox = null;

  content.addEventListener('click', (event) => {
    if (event.defaultPrevented || event.button !== 0) return;
    if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;

    const target = event.target instanceof Element ? event.target : null;
    const link = target?.closest('figure > a');
    if (!link || !content.contains(link) || !isLightboxLink(link)) return;

    event.preventDefault();
    if (!lightbox) lightbox = createLightbox();
    lightbox.open(link);
  });
}
