import { readFileSync } from 'node:fs';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';

const index = readFileSync('../webapp/apps-script/Index.html', 'utf8');

async function open(viewer: Record<string, unknown> = {}, publication = '{}') {
  document.documentElement.innerHTML = index
    .replace(/<\?!= include\('([^']+)'\) \?>/g,
      (_, name: string) => readFileSync('../webapp/apps-script/' + name + '.html', 'utf8'))
    .replace('<?!= publicationJson ?>', publication)
    .replace('<?!= viewerJson ?>', JSON.stringify({local: true, isAdmin: true, adminContext: 'qa-grant', ...viewer}));
  const scripts = document.querySelectorAll<HTMLScriptElement>('script:not([src]):not([type="application/json"])');
  for (const script of scripts) await window.eval(script.textContent || '');
}

function openSettings() {
  if (!document.querySelector('[data-admin-route="business"]')) document.querySelector<HTMLButtonElement>('#admin-nav')!.click();
  document.querySelector<HTMLButtonElement>('[data-admin-route="business"]')!.click();
}

beforeEach(() => {
  vi.useFakeTimers();
  history.replaceState(null, '', '/');
});
afterEach(() => {
  vi.clearAllTimers();
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

it('starts with NPS visible or hidden and keeps navigation usable', async () => {
  for (const visible of [true, false]) {
    await open({evolutionNpsVisible: visible});
    expect(document.getElementById('screen-title'))
      .toHaveAccessibleName(visible ? 'Evolución NPS' : 'Comentarios');
    expect(document.getElementById('content')?.innerHTML).not.toBe('');
  }
});

it('saves both toggle states without reloading and updates public navigation', async () => {
  await open();
  openSettings();
  await vi.runOnlyPendingTimersAsync();
  for (const visible of [false, true]) {
    document.querySelector<HTMLInputElement>('#evolution-visible')!.checked = visible;
    document.querySelector<HTMLButtonElement>('#evolution-save')!.click();
    await vi.runOnlyPendingTimersAsync();
    expect(document.querySelector<HTMLButtonElement>('#evolution-save')!.disabled).toBe(false);
    document.querySelector<HTMLButtonElement>('#primary-nav [data-view="nps-analysis"]')!.click();
    expect(Boolean(document.querySelector('#primary-nav [data-view="summary"]'))).toBe(visible);
    openSettings();
    await vi.runOnlyPendingTimersAsync();
    expect(document.querySelector<HTMLInputElement>('#evolution-visible')!.checked).toBe(visible);
  }
});

it('waits for persisted visibility before allowing a change', async () => {
  let success: (value: unknown) => void;
  let resolveSettings: typeof success;
  const run = {
    withSuccessHandler(callback: typeof success) { success = callback; return this; },
    withFailureHandler() { return this; },
    getAdminConsole() { success({access:{ready:true},latest:[],publications:0,audiences:0,reports:0}); },
    getEvolutionNpsSettings() { resolveSettings = success; },
    saveEvolutionNpsSettings: vi.fn((visible: boolean) => success({visible, reportUrl: ''})),
  };
  vi.stubGlobal('google', {script: {run}});
  await open({local: false});
  openSettings();
  await vi.advanceTimersByTimeAsync(0);
  const input = document.querySelector<HTMLInputElement>('#evolution-visible')!;
  const button = document.querySelector<HTMLButtonElement>('#evolution-save')!;
  expect(input.disabled).toBe(true);
  expect(button.disabled).toBe(true);
  resolveSettings!({visible: false});
  await vi.advanceTimersByTimeAsync(0);
  expect(input.disabled).toBe(false);
  expect(input.checked).toBe(false);
  expect(document.getElementById('evolution-status')?.textContent).toContain('oculta');
  input.click();
  expect(document.getElementById('evolution-status')?.textContent).toContain('Sin guardar:');
  button.click();
  await vi.advanceTimersByTimeAsync(0);
  expect(run.saveEvolutionNpsSettings).toHaveBeenCalledWith(true, '', 'qa-grant');
  expect(document.getElementById('evolution-status')?.textContent).toContain('visible');
});

it.each([
  [false, 'https://docs.google.com/presentation/d/report_1/edit?usp=sharing', true],
  [false, 'https://docs.google.com.evil.test/presentation/d/report/edit', false],
  [false, 'https://docs.google.com@evil.test/presentation/d/report/edit', false],
  [false, 'https://docs.google.com/presentation/d/report%22/edit', false],
  [false, 'https://docs.google.com/presentation/d//edit', false],
  [false, 'https://docs.google.com/presentation/d/report_1', true],
  [false, 'javascript:alert(1)', false],
  [false, 'informe.pptx', false],
  [true, 'informe.pptx', true],
  [true, '../informe.pptx', false],
])('validates report links (local=%s, url=%s)', async (local, reportUrl, accepted) => {
  await open({local, reportUrl});
  const link = document.querySelector<HTMLAnchorElement>('#report-link')!;
  expect(link.hidden).toBe(!accepted);
  expect(link.hasAttribute('href')).toBe(accepted);
});

it('starts and records activity without crypto.randomUUID', async () => {
  const getRandomValues = vi.fn((bytes: Uint8Array) => bytes.fill(7));
  vi.stubGlobal('crypto', {getRandomValues});
  let success: (value: unknown) => void;
  const run = {
    withSuccessHandler(callback: typeof success) { success = callback; return this; },
    withFailureHandler() { return this; },
    recordActivityEvents: vi.fn((events: {sessionId: string}[]) => success({accepted: events.length})),
  };
  vi.stubGlobal('google', {script: {run}});
  await open({local: false});
  await vi.runOnlyPendingTimersAsync();
  expect(document.getElementById('screen-title')).toHaveAccessibleName('Evolución NPS');
  expect(run.recordActivityEvents).toHaveBeenCalledOnce();
  const events = run.recordActivityEvents.mock.calls[0][0];
  expect(events).toHaveLength(2);
  expect(getRandomValues).toHaveBeenCalledOnce();
  for (const event of events) expect(event.sessionId).toBe('07'.repeat(16));
});

it('shows bootstrap errors as text instead of leaving an empty screen', async () => {
  await open({}, '{');
  expect(document.querySelector('#content .error')?.textContent)
    .toContain('No se ha podido abrir la edición:');
});

// Keep the deferred-shell fixture aligned with screens.dashboard in publication.json.
// A missing or unknown metric_basis must never expose legacy NPS as monthly NPS.
function deferredSnapshot(metricBasis: string | undefined) {
  return {
    schema_version: '5.1',
    scope: {key: 'edition', owner_support_company: 'BBVA España', year: '2026', month: '11'},
    filters: {service_origin: 'BBVA España', year: '2026', month: '11'},
    screens: {
      dashboard: {
        ...(metricBasis === undefined ? {} : {metric_basis: metricBasis}),
        context_label: 'Noviembre 2026',
        scope: {
          cumulative: {
            label: 'Datos acumulados hasta Noviembre 2026',
            kpis: {comments: 30, nps_average: 7.4, detractor_count: 6, promoter_count: 16},
          },
          period: {
            label: 'Noviembre 2026',
            base_label: 'Octubre 2026',
            kpis: {comments: 20, nps_average: 7.5, classic_nps: 35, detractor_rate: 0.2, promoter_rate: 0.55},
            display: {classic_nps: '35,00'},
            show_deltas: true,
            deltas: {classic_nps: {value: 5, display: '+5,00 pts', favorable: true}},
          },
        },
      },
    },
  };
}

it.each([
  {mode: 'monthly', basis: 'calendar_month_v1'},
  {mode: 'missing basis', basis: undefined},
  {mode: 'unsupported basis', basis: 'legacy'},
  {mode: 'RPC failure', basis: undefined},
])('loads a deferred snapshot and enforces the monthly contract ($mode)', async ({mode, basis}) => {
  vi.stubGlobal('DecompressionStream', undefined);
  let success: (value: unknown) => void;
  let failure: (error: Error) => void;
  const run = {
    withSuccessHandler(callback: typeof success) { success = callback; return this; },
    withFailureHandler(callback: typeof failure) { failure = callback; return this; },
    getPublishedShell: vi.fn(() => mode === 'RPC failure'
      ? failure(new Error('Snapshot no disponible'))
      : success({encoding: 'json', payload: deferredSnapshot(basis)})),
  };
  vi.stubGlobal('google', {script: {run}});
  await open({local: false, shellDeferred: true, scopeKey: 'edition'});
  expect(run.getPublishedShell).toHaveBeenCalledWith('edition', false);
  const content = document.getElementById('content')!;
  expect(content.querySelector('.loading-state, .loading, .loading-skeleton')).toBeNull();
  expect(content.getAttribute('aria-busy')).toBe('false');
  if (mode === 'RPC failure') {
    expect(content.querySelector('.error')?.textContent).toContain('Snapshot no disponible');
    expect(content.querySelector('.context-card')).toBeNull();
  } else if (mode === 'monthly') {
    expect(content.querySelector('.context-card')).not.toBeNull();
    expect(Array.from(content.querySelectorAll('.context-card .metric-card span'), item => item.textContent))
      .toEqual(['Comentarios', 'Score medio', 'Detractores', 'Promotores']);
    const nps = content.querySelector('.monthly-evolution-kpis .metric-card');
    expect(nps?.querySelector('span')?.textContent).toBe('NPS');
    expect(nps?.querySelector('strong')?.textContent).toBe('35,00');
    expect(nps?.querySelector('.metric-delta')?.textContent).toBe('+5,00 pts');
    expect(content.textContent).toContain('Variaciones respecto a Octubre 2026.');
    expect(content.textContent).not.toContain('Esta edición utiliza la metodología anterior');
  } else {
    expect(content.querySelector('.context-card')).toBeNull();
    expect(content.querySelector('.monthly-evolution-kpis')).toBeNull();
    expect(content.textContent).toContain('Esta edición utiliza la metodología anterior');
    content.querySelector<HTMLButtonElement>('[data-detail="daily"]')!.click();
    expect(content.textContent).toContain('Esta edición utiliza la metodología anterior');
    expect(content.querySelector('#daily-kpis')).toBeNull();
    document.querySelector<HTMLButtonElement>('#primary-nav [data-view="nps-analysis"]')!.click();
    expect(content.textContent).toContain('Qué dicen los clientes');
    content.querySelector<HTMLButtonElement>('[data-detail="gaps"]')!.click();
    expect(content.textContent).toContain('Regenera y publica esta edición para consultar brechas frente al mes anterior.');
  }
});

it('never renders administration or a dataset link for newsletter entries, even if a stale viewer is admin', async()=>{
  history.replaceState(null,'','/#admin/business/evolution');
  await open({isAdmin:true,causalMethodLocked:true,reportUrl:'https://docs.google.com/presentation/d/report/edit'});
  expect(document.querySelector('#admin-nav')).toBeNull();
  expect(document.querySelector('#secondary-nav')).not.toBeVisible();
  expect(document.querySelector('[data-published-data]')).toBeNull();
  expect(document.querySelector('#report-link')).toHaveAccessibleName('Informes');
});


it('groups the published report immediately before Administration and keeps its URL across routes', async () => {
  await open({reportUrl:'https://docs.google.com/presentation/d/report_1/edit'});
  let report = document.querySelector<HTMLAnchorElement>('#report-link')!;
  expect(report).toHaveClass('nav-button', 'nav-utility-start');
  expect(report.nextElementSibling).toBe(document.getElementById('admin-nav'));
  expect(report.hidden).toBe(false);
  expect(report.target).toBe('_blank');
  expect(report.rel).toBe('noopener noreferrer');
  document.querySelector<HTMLButtonElement>('#admin-nav')!.click();
  report = document.querySelector<HTMLAnchorElement>('#report-link')!;
  expect(report.href).toBe('https://docs.google.com/presentation/d/report_1/edit');
  expect(report.nextElementSibling).toBe(document.getElementById('admin-nav'));
  expect(document.querySelector('#screen-markets')).not.toBeVisible();
  expect(document.querySelector('#screen-filters')).not.toBeVisible();
});

it('loads the public newsletter, recovers from a missing RPC and saves without an admin grant', async () => {
  let success: (value: unknown) => void;
  const email = 'reader@bbva.com';
  const geographies = [{key: 'ar', name: 'BBVA Argentina'}, {key: 'mx', name: 'BBVA México'}];
  const recipients: Array<Record<string, unknown>> = [];
  const run = {
    withSuccessHandler(callback: typeof success) { success = callback; return this; },
    withFailureHandler() { return this; },
    getMyNewsletter: undefined as (() => void) | undefined,
    saveMyNewsletter: vi.fn((payload: Record<string, unknown>) => {
      recipients.push({...payload, id: 'sub-1', ownerSupportCompany: geographies.find(item => item.key === payload.audienceKey)?.name});
      success({saved: true});
    }),
  };
  vi.stubGlobal('google', {script: {run}});
  await open({local: false, isAdmin: false, initialView: 'subscriptions', email});
  await vi.advanceTimersByTimeAsync(0);
  const button = document.querySelector<HTMLButtonElement>('#personal-new')!;
  const retry = document.querySelector<HTMLButtonElement>('#personal-retry')!;
  expect(button.disabled).toBe(true);
  expect(retry.hidden).toBe(false);
  expect(document.getElementById('personal-status')?.textContent).toContain('getMyNewsletter');
  expect(document.querySelectorAll('#primary-nav [data-view="subscriptions"] svg path')).toHaveLength(2);
  expect(document.getElementById('screen-title')).toHaveAccessibleName('Mi Newsletter');
  expect(document.querySelector('#content .section-hero')).toBeNull();
  run.getMyNewsletter = vi.fn(() => success({email, geographies, recipients, history: []}));
  retry.click();
  await vi.advanceTimersByTimeAsync(0);
  expect(button.disabled).toBe(false);
  expect(retry.hidden).toBe(true);
  const flags = document.getElementById('screen-markets')!;
  expect(flags.querySelectorAll('.geography-tab img.radar-flag')).toHaveLength(2);
  expect(flags.querySelector('[aria-pressed="true"]')?.textContent).toBe('Argentina');
  flags.querySelector<HTMLButtonElement>('[data-market="BBVA México"]')!.click();
  expect(flags.querySelector('[aria-pressed="true"]')?.textContent).toBe('México');
  document.querySelector<HTMLButtonElement>('#personal-editor [data-close-editor]')!.click();
  button.click();
  const form = document.querySelector<HTMLFormElement>('#personal-editor form')!;
  expect(form.querySelector('[name="country"]')).toBeNull();
  expect(form.querySelectorAll('select')).toHaveLength(1);
  form.querySelector<HTMLSelectElement>('[name="language"]')!.value = 'tr';
  form.dispatchEvent(new Event('submit', {bubbles: true, cancelable: true}));
  await vi.advanceTimersByTimeAsync(0);
  expect(run.saveMyNewsletter).toHaveBeenCalledWith({id: '', email, audienceKey: 'mx', language: 'tr', active: true});
  expect(document.querySelector('#subscriptions-list')?.textContent).toContain('BBVA México');
  expect(button.hidden).toBe(true);
  flags.querySelector<HTMLButtonElement>('[data-market="BBVA Argentina"]')!.click();
  expect(document.querySelector('#subscriptions-list')?.textContent).not.toContain('BBVA México');
  expect(button.hidden).toBe(false);
  expect(document.getElementById('personal-editor')).not.toBeVisible();
});

it('newsletter access uses committed shared filters; closing is not applying and chips undo the selection', async () => {
  let success: (value: unknown) => void;
  const run = {
    withSuccessHandler(callback: typeof success) { success = callback; return this; },
    withFailureHandler() { return this; },
    getNewsletterAdoption: vi.fn(() => success({
      generatedAt: '2026-12-03T12:00:00Z', adoptionUsers: [], adoptionTrend: [], tracking: {},
      options: {scopes: [{key: 'scope-ar', label: 'Argentina'}], periods: ['2026-08']},
    })),
  };
  vi.stubGlobal('google', {script: {run}});
  history.replaceState(null, '', '/#admin/newsletterAccess/evolution');
  await open({local: false});
  await vi.advanceTimersByTimeAsync(0);
  const filters = document.getElementById('access-filters')!;
  const show = () => filters.querySelector<HTMLButtonElement>('[aria-haspopup="dialog"]')!.click();
  const change = (value: string) => {
    const input = filters.querySelector<HTMLInputElement>('input[name="email"]')!;
    input.value = value;
    input.dispatchEvent(new Event('input', {bubbles: true}));
  };
  show();
  change('reader');
  expect(run.getNewsletterAdoption).toHaveBeenCalledTimes(1);
  filters.querySelector<HTMLButtonElement>('[data-close]')!.click();
  show();
  expect(filters.querySelector<HTMLInputElement>('input[name="email"]')!.value).toBe('');
  change('reader');
  filters.querySelector('form')!.dispatchEvent(new Event('submit', {bubbles: true, cancelable: true}));
  await vi.advanceTimersByTimeAsync(0);
  expect(run.getNewsletterAdoption).toHaveBeenCalledTimes(2);
  expect(run.getNewsletterAdoption).toHaveBeenLastCalledWith({email: 'reader', scopeKey: '', period: '', start: '', end: ''}, 'qa-grant');
  expect(filters.querySelector('.filter-chips')?.textContent).toContain('Usuario: reader');
  filters.querySelector<HTMLButtonElement>('.filter-chip[aria-label="Quitar filtro Usuario"]')!.click();
  await vi.advanceTimersByTimeAsync(0);
  expect(run.getNewsletterAdoption).toHaveBeenCalledTimes(3);
  expect(filters.querySelector('.filter-chips')?.textContent).toBe('');
});


it('clones the newsletter test form and enables bulk delivery only after the current scope is tested', async () => {
  let success: (value: unknown) => void;
  let failure: (error: Error) => void;
  let failTest = true;
  const tested = new Set<string>();
  const catalog = [
    {scopeKey: 'ar-current', audienceKey: 'ar', ownerSupportCompany: 'BBVA Argentina', surveyType: 'canal', taxonomyChannel: 'Todos'},
    {scopeKey: 'mx-current', audienceKey: 'mx', ownerSupportCompany: 'BBVA México', surveyType: 'termico', taxonomyChannel: 'Todos'},
  ];
  const run = {
    withSuccessHandler(callback: typeof success) { success = callback; return this; },
    withFailureHandler(callback: typeof failure) { failure = callback; return this; },
    getNewsletterWorkspace: vi.fn((scope: string) => success({
      scope: {scopeKey: scope, audienceKey: catalog.find(item => item.scopeKey === scope)?.audienceKey},
      subject: 'NPS e incidencias relacionadas', presentationUrl: 'https://docs.google.com/presentation/d/report/edit',
      sender: {ready: true}, activeCount: 1, testVerified: tested.has(scope), recipients: [],
      geographies: catalog.map(item => ({key: item.audienceKey, name: item.ownerSupportCompany})),
    })),
    testNewsletter: vi.fn((scope: string) => {
      if (failTest) { failure(new Error('Gmail no ha confirmado la prueba')); return; }
      tested.add(scope); success({sent: 1});
    }),
    sendNewsletter: vi.fn(() => success({sent: 1})),
  };
  vi.stubGlobal('google', {script: {run}});
  vi.stubGlobal('confirm', () => true);
  history.replaceState(null, '', '/#admin/subscribers/evolution');
  await open({local: false, email: 'admin@bbva.com', selectedScopeKey: 'ar-current', scopeKey: 'ar-current', publicationCatalog: catalog});
  await vi.advanceTimersByTimeAsync(0);
  const form = document.querySelector<HTMLFormElement>('#newsletter-test-form')!;
  const test = document.querySelector<HTMLButtonElement>('#newsletter-test')!;
  const send = document.querySelector<HTMLButtonElement>('#newsletter-send')!;
  const geography = form.querySelector<HTMLSelectElement>('[name="country"]')!;
  expect(Array.from(form.querySelectorAll('input,select')).map(control => (control as HTMLInputElement).name)).toEqual(['email', 'language', 'country']);
  expect(test.parentElement).toBe(send.parentElement);
  expect(test.disabled).toBe(false);
  expect(send.disabled).toBe(true);
  form.dispatchEvent(new Event('submit', {bubbles: true, cancelable: true}));
  await vi.advanceTimersByTimeAsync(0);
  expect(send.disabled).toBe(true);
  failTest = false;
  form.dispatchEvent(new Event('submit', {bubbles: true, cancelable: true}));
  await vi.advanceTimersByTimeAsync(0);
  expect(run.testNewsletter).toHaveBeenLastCalledWith('ar-current', 'qa-grant');
  expect(send.disabled).toBe(false);
  geography.value = 'mx-current';
  geography.dispatchEvent(new Event('change', {bubbles: true}));
  await vi.advanceTimersByTimeAsync(0);
  expect(send.disabled).toBe(true);
  send.click();
  expect(run.sendNewsletter).not.toHaveBeenCalled();
  form.dispatchEvent(new Event('submit', {bubbles: true, cancelable: true}));
  await vi.advanceTimersByTimeAsync(0);
  expect(send.disabled).toBe(false);
  send.click();
  await vi.advanceTimersByTimeAsync(0);
  expect(run.sendNewsletter).toHaveBeenLastCalledWith('mx-current', 'qa-grant');
});


it.each([20, 30, 200])('explains the effective published gap threshold without recalculating it (%s)', async (min_n) => {
  const publication = deferredSnapshot('calendar_month_v1');
  const gaps = {
    comparison_basis: 'same_topic_previous_month_v1',
    min_n, base_label: 'Octubre 2026', figure: null, table: min_n === 30 ? [] : [{value: 'Acceso', n: 1, valid_n: 1, base_n: 1, gap_vs_base: null, comparison_status: 'insufficient_sample'}],
    subtitle: 'Solo se compara si ambos meses alcanzan el mínimo del mismo tópico.',
    empty_state: 'No hay tópicos comparables en este snapshot.',
  };
  await open({}, JSON.stringify({...publication, screens: {...publication.screens, comments: {
    controls: {channels: ['Web'], groups: ['Todos'], dimensions: ['Palanca'], defaults: {channel: 'Web', group: 'Todos', dimension: 'Palanca'}},
    gaps: {Web: {Palanca: gaps}},
  }}}));
  document.querySelector<HTMLButtonElement>('#primary-nav [data-view="nps-analysis"]')!.click();
  document.querySelector<HTMLButtonElement>('#content [data-detail="gaps"]')!.click();
  const text = document.getElementById('content')!.textContent;
  expect(text).toContain(`Mínimo: ${min_n} respuestas válidas por tópico en cada mes.`);
  expect(text).toContain('No hay tópicos comparables en este snapshot.');
  if (min_n !== 30) {
    expect(text).toContain('Acceso');
    expect(text).toContain('Muestra insuficiente');
  }
});
