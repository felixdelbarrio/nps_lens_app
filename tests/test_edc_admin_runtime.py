"""Exercise the shared adoption analytics and the authenticated admin boundary in Node."""

import subprocess
from pathlib import Path


def test_edc_admin_context_and_usage_analytics() -> None:
    root = Path("webapp/apps-script")
    source = "\n".join((root / name).read_text() for name in ("00_Config.gs", "20_Activity.gs"))
    script = (
        r"""
const assert=require('node:assert/strict');
const storage=new Map();
const CacheService={getScriptCache:()=>({get:key=>storage.get(key)||null,put:(key,value)=>storage.set(key,value)})};
const PropertiesService={getScriptProperties:()=>({getProperty:()=>''})};
const Utilities={getUuid:()=> 'f47ac10b-58cc-4372-a567-0e02b2c3d479',formatDate:date=>date.toISOString().slice(0,10)};
"""
        + source
        + r"""
const admin={domainAllowed:true,isAdmin:true,email:'one@bbva.com'};
const reader={domainAllowed:true,isAdmin:false,email:'reader@bbva.com'};
const grant=_issueAdminContext_(admin);
_assertAdminContext_(admin,grant);
assert.throws(()=>_assertAdminContext_(admin,''),/directamente/);
assert.throws(()=>_assertAdminContext_({...admin,email:'other@bbva.com'},grant),/directamente/);
assert.throws(()=>_assertAdminContext_(reader,grant),/administradores/);
storage.clear();assert.throws(()=>_assertAdminContext_(admin,grant),/directamente/);
const now=new Date('2026-12-02T15:00:00Z');
const event=(date,email,session,type,detail='',status='ok')=>[new Date(date),email,session,type,'summary','summary',0,0,status,detail,'3.1.0'];
const raw=[event('2026-12-02T10:00:00Z','one@bbva.com','shared','app_enter','DESKTOP'),
 event('2026-12-02T10:01:00Z','one@bbva.com','shared','view'),
 event('2026-12-02T10:02:00Z','two@bbva.com','shared','view'),
 event('2026-12-02T10:03:00Z','one@bbva.com','shared','server_call'),
 event('2026-12-02T10:04:00Z','one@bbva.com','shared','server_call','','error'),
 event('2026-12-02T10:05:00Z','outside@example.com','outside','view'),
 event('2026-12-03T10:00:00Z','one@bbva.com','future','view')];
const input=_normalizeUsageRows_(raw,now);
assert.equal(input.tracking.rowsAnalyzed,4);
assert.equal(input.tracking.excludedAnonymous,1);
assert.equal(input.tracking.excludedInvalid,1);
const usage=_buildNpsUsageAnalytics_(input.rows,'UTC',now,input.tracking);
assert.equal(usage.kpis.usersToday,2);
assert.equal(usage.kpis.sessionsToday,2);
assert.equal(usage.kpis.eventsToday,4);
assert.equal(usage.kpis.errorsMonth,1);
assert.equal(usage.adoptionUsers.length,2);
assert.ok(usage.devices.some(item=>item.key==='UNKNOWN'));
assert.equal(usage.tracking.rowsAnalyzed,4);
"""
    )
    subprocess.run(["node", "-e", script], check=True, capture_output=True, text=True)
