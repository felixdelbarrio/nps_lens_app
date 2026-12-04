// News Radar indicator and skeleton markup; lifecycle adapted to React and Apps Script.
const activity = new WeakMap();
const escapeLoadingLabel = value => String(value).replace(/[&<>"']/g, char => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[char]));

export function loadingMarkup(mode = 'replace', label = 'Cargando contenido…') {
  return `<div class="loading" role="status" aria-live="polite"><span class="loading-spinner" aria-hidden="true"></span><span>${escapeLoadingLabel(label)}</span></div><div class="loading-skeleton" aria-hidden="true"${mode === 'replace' ? '' : ' hidden'}><span class="skeleton-heading"></span>${'<div class="skeleton-card"><span></span><span></span><span></span></div>'.repeat(3)}</div>`;
}

export function resetLoading(root) {
  const state = activity.get(root);
  if (state) { state.indicator.remove(); state.skeleton.remove(); activity.delete(root); }
  root.removeAttribute('data-loading');
  root.setAttribute('aria-busy', 'false');
}

export function beginLoading(root, mode = 'replace', label = 'Cargando contenido…') {
  let state = activity.get(root);
  // Replaced views own their own lifecycle; late completions cannot clear new loaders.
  if (state && state.indicator.parentNode !== root) { resetLoading(root); state = undefined; }
  if (!state) {
    const template = document.createElement('template');
    template.innerHTML = loadingMarkup(mode, label);
    const [indicator, skeleton] = Array.from(template.content.children);
    root.prepend(indicator, skeleton);
    state = { indicator, skeleton, pending: new Map() };
    activity.set(root, state);
  }
  const token = Symbol();
  state.pending.set(token, {mode, label});
  const refresh = () => {
    const pending = Array.from(state.pending.values());
    const active = pending.find(item => item.mode === 'replace') || pending.find(item => item.mode === 'append') || pending[0];
    if (!active) { resetLoading(root); return; }
    root.setAttribute('data-loading', active.mode);
    root.setAttribute('aria-busy', 'true');
    state.skeleton.hidden = active.mode !== 'replace';
    state.indicator.lastElementChild.textContent = active.label;
    if (active.mode === 'append') root.append(state.indicator);
    else if (root.firstElementChild !== state.indicator) root.prepend(state.indicator, state.skeleton);
  };
  refresh();
  return () => {
    if (activity.get(root) !== state || !state.pending.delete(token)) return;
    refresh();
  };
}
