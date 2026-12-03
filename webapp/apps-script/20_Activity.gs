const ACTIVITY_HEADERS = Object.freeze([
  'timestamp', 'user_email', 'session_id', 'event_name', 'area', 'section',
  'view', 'duration_ms', 'status', 'detail', 'version'
]);

// Only operation identifiers belong in diagnostics, never exception messages.
function _activityDetail_(event) {
  const operations = [
    'getActivityReport', 'getUsageAnalytics', 'getAdminConsole', 'getNewsletterAudit', 'getPublishedShell',
    'getEvolutionNpsSettings', 'saveEvolutionNpsSettings',
    'getPublicationSettings', 'savePublicationFolder',
    'getNewsletterWorkspace', 'saveNewsletterRecipient', 'selectPublicationScope',
    'revalidateNewsletterSender', 'testNewsletter', 'sendNewsletter',
    'importPublicationArchive', 'getMyNewsletter', 'saveMyNewsletter', 'deleteMyNewsletter', 'getMyNewsletterEdition', 'saveNewsletterFeedback', 'setNewsletterFeedbackState', 'getAdminFeedback', 'getNewsletterAccess', 'getNewsletterAdoption', 'getNewsletterDeliveryLog', 'deleteNewsletterRecipient'
  ];
  if (event.name === 'app_enter') return ['DESKTOP','MOBILE','TABLET'].includes(event.detail)?event.detail:'UNKNOWN';
  if (event.name === 'client_error') return 'client_error';
  if (event.name === 'view') return 'render';
  if (event.name === 'server_call' || event.name === 'snapshot_load') {
    return operations.indexOf(event.detail) >= 0 ? event.detail : 'unknown_operation';
  }
  return '';
}

function recordActivityEvents(events) {
  const viewer = _viewer_();
  _assertViewer_(viewer);
  const batch = Array.isArray(events) ? events.slice(0, NPS_LENS.maxActivityBatch) : [];
  if (!batch.length || !_property_('NPS_LENS_SPREADSHEET_ID')) return {accepted: 0};
  const now = Date.now();
  const values = batch.map(event => {
    const occurredAt = new Date(event.occurredAt || now);
    const timestamp = Number.isFinite(occurredAt.getTime()) && occurredAt.getTime() <= now + 300000 && occurredAt.getTime() >= now - 604800000
      ? occurredAt : new Date(now);
    return [timestamp, viewer.email, _cleanText_(event.sessionId, 80),
    _cleanText_(event.name || 'view', 80), _cleanText_(event.area, 60), _cleanText_(event.section, 80),
    _cleanText_(event.view, 100), Math.max(0, Math.round(Number(event.durationMs) || 0)),
    _cleanText_(event.status || 'ok', 30), _activityDetail_(event), 'v' + NPS_LENS.version];
  });
  const lock = LockService.getScriptLock();
  lock.waitLock(5000);
  try {
    const sheet = _sheet_(NPS_LENS.activitySheet);
    sheet.getRange(sheet.getLastRow() + 1, 1, values.length, ACTIVITY_HEADERS.length).setValues(values);
    const excess = sheet.getLastRow() - NPS_LENS.maxActivityRows - 1;
    if (excess > 0) sheet.deleteRows(2, excess);
    _recordNewsletterEvents_(batch,viewer.email);
  } finally { lock.releaseLock(); }
  return {accepted: values.length};
}

function getActivityReport(request, adminContext) {
  const viewer = _viewer_();
  _assertAdminContext_(viewer, adminContext);
  const options = request || {};
  const days = Math.min(365, Math.max(1, Number(options.days) || 30));
  const email = _cleanText_(options.email, 180).toLowerCase();
  const digest = Utilities.base64EncodeWebSafe(Utilities.computeDigest(Utilities.DigestAlgorithm.SHA_256, days + '|' + email)).slice(0,24);
  const cache = CacheService.getScriptCache(), cacheKey = _cacheKey_('activity-' + digest);
  const cached = cache.get(cacheKey);
  if (cached) return JSON.parse(cached);
  const cutoff = Date.now() - days * 86400000;
  const values = _readActivityRows_();
  const selected = values.filter(row => {
    const timestamp = row[0] instanceof Date ? row[0].getTime() : new Date(row[0]).getTime();
    return timestamp >= cutoff && (!email || String(row[1] || '').toLowerCase() === email);
  });
  const percentile95 = rows => {
    const durations = rows.map(row => Number(row[7]) || 0).filter(Boolean).sort((a, b) => a - b);
    return durations.length ? durations[Math.min(durations.length - 1, Math.floor(durations.length * .95))] : 0;
  };
  const counts = (source, column) => {
    const result = Object.create(null);
    source.forEach(row => { const key = String(row[column] || 'sin-dato'); result[key] = (result[key] || 0) + 1; });
    return Object.keys(result).map(name => ({name, events: result[name]})).sort((a, b) => b.events - a.events);
  };
  const performanceVersion = NPS_LENS.version.split('.').slice(0, 2).join('.');
  const performanceEvents = selected.filter(row => String(row[10] || '').indexOf('v' + performanceVersion + '.') === 0);
  const viewEvents = performanceEvents.filter(row => row[3] === 'view');
  const serverCalls = performanceEvents.filter(row => row[3] === 'server_call' || row[3] === 'snapshot_load');
  const users = counts(selected, 1).map(item => ({email: item.name, events: item.events}));
  const report = {
    generatedAt: new Date().toISOString(), periodDays: days,
    summary: {events: selected.length, performanceVersion, performanceEvents: performanceEvents.length,
      historicalEvents: selected.length - performanceEvents.length, users: users.length,
      sessions: new Set(selected.map(row => String(row[2] || '')).filter(Boolean)).size,
      errors: performanceEvents.filter(row => row[8] === 'error').length,
      serverP95Ms: percentile95(serverCalls), renderP95Ms: percentile95(viewEvents)},
    users, actions: counts(selected, 3), screens: counts(viewEvents, 4).slice(0, 30),
    slowCalls: serverCalls.slice().sort((a, b) => Number(b[7] || 0) - Number(a[7] || 0)).slice(0, 20).map(row => ({
      operation: String(row[9] || ''), duration_ms: Number(row[7]) || 0, status: String(row[8] || '')})),
    events: selected.slice(-1000).reverse().map(row => ({
      timestamp: row[0] instanceof Date ? row[0].toISOString() : String(row[0] || ''),
      user: String(row[1] || ''), session_id: String(row[2] || ''), name: String(row[3] || ''),
      area: String(row[4] || ''), section: String(row[5] || ''), view: String(row[6] || ''),
      duration_ms: Number(row[7]) || 0, status: String(row[8] || ''), detail: String(row[9] || ''),
      version: row[10] instanceof Date ? 'unknown' : String(row[10] || '')}))
  };
  const serialized = JSON.stringify(report);
  if (serialized.length < 90000) cache.put(cacheKey, serialized, 60);
  return report;
}

function _readActivityRows_() {
  const sheet=_sheet_(NPS_LENS.activitySheet), count=sheet.getLastRow()-1;
  return count>0?sheet.getRange(2,1,count,ACTIVITY_HEADERS.length).getValues():[];
}
function _usageText_(value) { return String(value==null?'':value).trim(); }
function _normalizeUsageRows_(raw, now) {
  const normalized=[],devices=new Map();let excludedInvalid=0,excludedAnonymous=0;
  raw.forEach(row=>{
    const email=_usageText_(row[1]).toLowerCase(),session=_usageText_(row[2]);
    if(row[3]==='app_enter'&&['DESKTOP','MOBILE','TABLET'].includes(row[9]))devices.set(email+'|'+session,row[9]);
  });
  raw.forEach(row=>{
    const date=new Date(row[0]),email=_usageText_(row[1]).toLowerCase(),session=_usageText_(row[2]),event=_usageText_(row[3]);
    if(!email.endsWith('@'+NPS_LENS.domain)){excludedAnonymous++;return;}
    if(!session||!Number.isFinite(date.getTime())||date>now){excludedInvalid++;return;}
    // Operational timings remain in Logs, not engagement KPIs. Failures are retained.
    if(row[8]!=='error'&&['server_call','snapshot_load'].includes(event))return;
    const type=row[8]==='error'||event==='client_error'?'ERROR':event==='view'?'VIEW':event==='app_enter'?'OPEN':'ACTION';
    normalized.push([date,email,session,type,_usageText_(row[5]||row[4]),event,'',devices.get(email+'|'+session)||'UNKNOWN']);
  });
  normalized.sort((a,b)=>a[0]-b[0]);
  return {rows:normalized,tracking:{rowsAnalyzed:normalized.length,excludedAnonymous,excludedInvalid,truncated:raw.length>=NPS_LENS.maxActivityRows}};
}
function getUsageAnalytics(request,adminContext) {
  if(adminContext===undefined){adminContext=request;request=null;}
  const viewer=_viewer_();_assertAdminContext_(viewer,adminContext);
  return _usageAnalytics_(_cleanText_(request?.email,180).toLowerCase());
}
function _usageAnalytics_(email='') {
  const suffix=email?'-'+Utilities.base64EncodeWebSafe(Utilities.computeDigest(Utilities.DigestAlgorithm.SHA_256,email)).slice(0,24):'';
  const cache=CacheService.getScriptCache(),key=_cacheKey_('usage-analytics'+suffix),cached=cache.get(key);
  if(cached)return JSON.parse(cached);
  const now=new Date(), input=_normalizeUsageRows_(_readActivityRows_(),now);
  const selected=email?input.rows.filter(row=>String(row[1]).includes(email)):input.rows;
  const result=_buildNpsUsageAnalytics_(selected,Session.getScriptTimeZone(),now,{...input.tracking,rowsAnalyzed:selected.length});
  const serialized=JSON.stringify(result);if(serialized.length<90000)cache.put(key,serialized,60);
  return result;
}

function _buildNpsUsageAnalytics_(rows, timeZone, now, tracking) {
  const indexes = {timestamp:0,user_email:1,session_id:2,event_type:3,view:4,action:5,detail:6,device:7};
  const today = _npsUsageDateKey_(now, timeZone);
  const month = today.slice(0, 7);
  const year = today.slice(0, 4);
  const currentWeek = _npsUsageWeekKey_(today);
  const previousWeek = _npsUsageOffsetDateKey_(currentWeek, -7);
  const previousComparableEnd = _npsUsageOffsetDateKey_(today, -7);
  const daily = Object.create(null);
  const users = Object.create(null);
  const views = Object.create(null);
  const actions = Object.create(null);
  const devices = Object.create(null);
  const unique = { day: {}, month: {}, year: {}, week: {}, previousWeek: {} };
  const sessions = { day: {}, month: {}, year: {}, week: {}, previousWeek: {} };
  let eventsToday = 0;
  let errorsMonth = 0;

  const adoption = new Map();
  const adoptionStart = now.getTime() - 30 * 86400000;
  (rows || []).forEach(function (row) {
    const timestamp = row[indexes.timestamp];
    if (!(timestamp instanceof Date) || !Number.isFinite(timestamp.getTime()) || timestamp > now) return;
    const dateKey = _npsUsageDateKey_(timestamp, timeZone);
    const email = String(row[indexes.user_email]||'').trim().toLowerCase();
    if (!email) return;
    const rawSession = _usageText_(row[indexes.session_id]);
    if (!rawSession) return;
    const sessionId = email + '|' + rawSession;
    if (dateKey >= currentWeek && dateKey <= today) {
      unique.week[email] = true; sessions.week[sessionId] = true;
    } else if (dateKey >= previousWeek && dateKey <= previousComparableEnd) {
      unique.previousWeek[email] = true; sessions.previousWeek[sessionId] = true;
    }
    if (!adoption.has(email)) adoption.set(email, { email, sessions: new Set(), events: 0, first: timestamp, last: timestamp,
      recentSessions: new Set(), recentEvents: 0 });
    const active = adoption.get(email);
    active.sessions.add(rawSession);
    active.events++;
    if (timestamp < active.first) active.first = timestamp;
    if (timestamp > active.last) active.last = timestamp;
    if (timestamp.getTime() >= adoptionStart) {
      active.recentSessions.add(rawSession);
      active.recentEvents++;
    }
    const day = daily[dateKey] || (daily[dateKey] = { users: {}, sessions: {}, events: 0, errors: 0 });
    day.users[email] = true; day.sessions[sessionId] = true; day.events += 1;
    if (dateKey.slice(0, 4) !== year) return;
    const type = _usageText_(row[indexes.event_type]);
    const view = _usageText_(row[indexes.view]).toLowerCase();
    const action = _usageText_(row[indexes.action]);
    const device = _usageText_(row[indexes.device]) || 'UNKNOWN';
    const item = users[email] || (users[email] = {
      email: email, sessions: {}, activeDays: {}, views: 0, actions: 0, errors: 0, events: 0,
      firstSeenAt: timestamp, lastSeenAt: timestamp
    });
    item.events++;
    item.sessions[sessionId] = true;
    item.activeDays[dateKey] = true;
    item.firstSeenAt = timestamp < item.firstSeenAt ? timestamp : item.firstSeenAt;
    item.lastSeenAt = timestamp > item.lastSeenAt ? timestamp : item.lastSeenAt;
    unique.year[email] = true;
    sessions.year[sessionId] = true;
    if (dateKey === today) {
      unique.day[email] = true; sessions.day[sessionId] = true; eventsToday += 1;
    }
    if (dateKey.slice(0, 7) === month) {
      unique.month[email] = true; sessions.month[sessionId] = true;
    }
    if (type === 'VIEW' && view) {
      item.views += 1;
      views[view] = (views[view] || 0) + 1;
    } else if (type === 'ACTION' || type === 'FILTER') {
      item.actions += 1;
      if (action) actions[action] = (actions[action] || 0) + 1;
    } else if (type === 'ERROR') {
      item.errors += 1; day.errors += 1;
      if (dateKey.slice(0, 7) === month) errorsMonth += 1;
    }
    devices[device] = (devices[device] || 0) + 1;
  });

  const ranking = Object.keys(users).map(function (email) {
    const item = users[email];
    return {
      email: email, sessions: Object.keys(item.sessions).length,
      activeDays: Object.keys(item.activeDays).length, views: item.views,
      actions: item.actions, errors: item.errors, events: item.events,
      firstSeenAt: item.firstSeenAt.toISOString(), lastSeenAt: item.lastSeenAt.toISOString()
    };
  }).sort(function (a, b) {
    return b.activeDays - a.activeDays || b.sessions - a.sessions || b.views - a.views ||
      a.email.localeCompare(b.email);
  });
  const leastActive = ranking.slice().sort(function (a, b) {
    return a.activeDays - b.activeDays || a.sessions - b.sessions || a.views - b.views ||
      a.lastSeenAt.localeCompare(b.lastSeenAt);
  });
  const dailyTrend = [];
  for (let offset = -29; offset <= 0; offset += 1) {
    const key = _npsUsageOffsetDateKey_(today, offset);
    const item = daily[key] || { users: {}, sessions: {}, events: 0, errors: 0 };
    dailyTrend.push({
      date: key, users: Object.keys(item.users).length, sessions: Object.keys(item.sessions).length,
      events: item.events, errors: item.errors
    });
  }
  const currentWeekUsers = Object.keys(unique.week).length;
  const previousWeekUsers = Object.keys(unique.previousWeek).length;
  const currentWeekSessions = Object.keys(sessions.week).length;
  const previousWeekSessions = Object.keys(sessions.previousWeek).length;
  return {
    generatedAt: now.toISOString(),
    kpis: {
      usersToday: Object.keys(unique.day).length,
      usersMonth: Object.keys(unique.month).length,
      usersYear: Object.keys(unique.year).length,
      sessionsToday: Object.keys(sessions.day).length,
      sessionsMonth: Object.keys(sessions.month).length,
      sessionsYear: Object.keys(sessions.year).length,
      eventsToday: eventsToday,
      errorsMonth: errorsMonth
    },
    weekOverWeek: {
      users: currentWeekUsers, previousUsers: previousWeekUsers,
      usersChangePct: _npsUsageChangePct_(currentWeekUsers, previousWeekUsers),
      sessions: currentWeekSessions, previousSessions: previousWeekSessions,
      sessionsChangePct: _npsUsageChangePct_(currentWeekSessions, previousWeekSessions)
    },
    dailyTrend: dailyTrend.slice(-14),
    adoptionTrend: dailyTrend,
    topViews: _npsUsageCountRanking_(views),
    topActions: _npsUsageCountRanking_(actions),
    devices: _npsUsageCountRanking_(devices),
    adoptionUsers: [...adoption.values()].map(row => ({
      email: row.email, sessions: row.sessions.size, events: row.events,
      recentSessions: row.recentSessions.size, recentEvents: row.recentEvents,
      firstSeenAt: row.first.toISOString(), lastSeenAt: row.last.toISOString()
    })).sort((a, b) => b.lastSeenAt.localeCompare(a.lastSeenAt) || a.email.localeCompare(b.email)),
    mostActive: ranking.slice(0, 10),
    leastActive: leastActive.slice(0, 10),
    tracking: Object.assign({}, tracking || {}, {
      coverageStart: rows && rows.length && rows[0][indexes.timestamp] instanceof Date ?
        rows[0][indexes.timestamp].toISOString() : ''
    })
  };
}

function _npsUsageCountRanking_(counts) {
  return Object.keys(counts || {}).map(function (key) {
    return { key: key, count: counts[key] };
  }).sort(function (a, b) { return b.count - a.count || a.key.localeCompare(b.key); });
}

function _npsUsageChangePct_(current, previous) {
  if (!previous) return current ? null : 0;
  return Math.round((current - previous) / previous * 1000) / 10;
}

function _npsUsageDateKey_(value, timeZone) {
  return Utilities.formatDate(value, timeZone, 'yyyy-MM-dd');
}

function _npsUsageOffsetDateKey_(dateKey, offset) {
  const date = new Date(dateKey + 'T00:00:00Z');
  date.setUTCDate(date.getUTCDate() + offset);
  return date.toISOString().slice(0, 10);
}

function _npsUsageWeekKey_(dateKey) {
  const date = new Date(dateKey + 'T00:00:00Z');
  const day = date.getUTCDay() || 7;
  date.setUTCDate(date.getUTCDate() - day + 1);
  return date.toISOString().slice(0, 10);
}
