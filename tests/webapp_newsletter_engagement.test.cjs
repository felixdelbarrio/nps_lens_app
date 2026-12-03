/* Apps Script contract tests, using real production functions and in-memory services. */
const assert = require('node:assert/strict');
const test = require('node:test');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const crypto = require('node:crypto');
const root = path.join(__dirname, '../webapp/apps-script');
class Sheet {
  constructor(headers) {this.data=[Array.from(headers)];}
  getLastRow(){return this.data.length;}
  getLastColumn(){return Math.max(...this.data.map(row=>row.length));}
  appendRow(row){this.data.push(Array.from(row));}
  deleteRow(row){this.data.splice(row-1,1);}
  deleteRows(row,count){this.data.splice(row-1,count);}
  setFrozenRows(){}
  clearContents(){this.data=[];}
  getRange(r,c,n=1,m=1){const self=this;return {
    getValues(){return Array.from({length:n},(_,i)=>Array.from({length:m},(_,j)=>self.data[r-1+i]?.[c-1+j]??''));},
    setValues(values){for(let i=0;i<n;i++){self.data[r-1+i]??=[];for(let j=0;j<m;j++)self.data[r-1+i][c-1+j]=values[i][j];}return this;},
    setValue(value){return this.setValues([[value]]);},
    createTextFinder(value){return {matchEntireCell(){return this;},findNext(){for(let i=r-1;i<r-1+n;i++)if(String(self.data[i]?.[c-1])===String(value))return {getRow:()=>i+1};return null;}};}
  };}
}
function runtime(){
  const sheets=new Map(), properties=new Map(), accepted=[], cache=new Map();let email='admin@bbva.com',admin=true,failAt=Infinity;
  const geography=[{scopeKey:'scope-ar',audienceKey:'ar',ownerSupportCompany:'BBVA Argentina',year:'2026',month:'08',surveyType:'canal',taxonomyChannel:'Todos',causalMethodLabel:'Journeys rotos'}, {scopeKey:'scope-mx',audienceKey:'mx',ownerSupportCompany:'BBVA México',year:'2026',month:'08',surveyType:'termico',taxonomyChannel:'Todos',causalMethodLabel:'Journeys rotos'}];
  const book={getSheetByName:n=>sheets.get(n)||null,insertSheet:n=>{const sheet=new Sheet([]);sheet.data=[];sheets.set(n,sheet);return sheet;},getId:()=> 'sheet',getUrl:()=> 'https://example.test/sheet'};
  const env={Date,Map,Set,console:{log(){}},
    Utilities:{getUuid:()=>crypto.randomUUID(),DigestAlgorithm:{SHA_256:'sha256'},Charset:{UTF_8:'utf8'},computeDigest:(algorithm,value)=>crypto.createHash(algorithm).update(value).digest(),base64EncodeWebSafe:value=>Buffer.from(value).toString('base64url'),base64Encode:value=>Buffer.from(value).toString('base64'),formatDate:d=>d.toISOString().slice(0,10)},
    LockService:{getScriptLock:()=>({waitLock(){},releaseLock(){}})},CacheService:{getScriptCache:()=>({get:k=>cache.get(k),put:(k,v)=>cache.set(k,v),remove:k=>cache.delete(k),getAll:()=>({}),putAll(){}})},
    PropertiesService:{getScriptProperties:()=>({getProperty:k=>properties.get(k),setProperties:obj=>Object.entries(obj).forEach(([k,v])=>properties.set(k,v))})},
    ScriptApp:{requireAllScopes(){},AuthMode:{FULL:'full'},getService:()=>({getUrl:()=> 'https://example.test/app'})},Session:{getScriptTimeZone:()=> 'UTC',getEffectiveUser:()=>({getEmail:()=>email})},SpreadsheetApp:{openById:()=>book,flush(){}},Gmail:{Users:{Messages:{send({raw}){if(accepted.length===failAt)throw Error('failure');accepted.push(Buffer.from(raw,'base64url').toString('utf8'));return {id:String(accepted.length)};}}}},
    _publicationRows_:()=>geography,_selectablePublication_:()=>true,_publicationByKey_:key=>geography.find(item=>item.scopeKey===key)||null,_surveyLabel_:x=>x,_reportUrl_:()=> 'https://docs.google.com/presentation/d/example/edit',_latestPublications_:()=>geography};
  vm.createContext(env);
  for(const name of ['00_Config.gs','00_Brand.gs','20_Activity.gs','30_Administration.gs','40_Newsletter.gs','41_NewsletterEngagement.gs'])vm.runInContext(fs.readFileSync(path.join(root,name),'utf8'),env,{filename:name});
  const read=code=>vm.runInContext(code,env);
  env._viewer_=()=>({email,isAdmin:admin,role:admin?'admin':'viewer',domainAllowed:email.endsWith('@bbva.com'),adminSource:'configured'});
  env._assertAdminContext_=(viewer,token)=>{env._assertAdmin_(viewer);if(token!=='grant')throw Error('no grant');};
  env._spreadsheet_=()=>book;
  env._sheet_=name=>{const sheet=book.getSheetByName(name);if(!sheet)throw Error('not initialized: '+name);return sheet;};
  env._newsletterSenderIdentity_=()=>({ready:true,effective:'nps-lens.group@bbva.com'});
  env._publishedNewsletterInsight_=()=>({scorecard:[],quotes:[],signals:[],product:'NPS',period:'2026-08'});
  env._evolutionNpsVisible_=()=>true;
  properties.set('NPS_LENS_ADMIN_EMAILS','admin@bbva.com');properties.set('NPS_LENS_SPREADSHEET_ID','sheet');
  for(const [name,headers] of read('[[NPS_LENS.recipientsSheet,NEWSLETTER_RECIPIENT_HEADERS],[NPS_LENS.newsletterDeliverySheet,NEWSLETTER_DELIVERY_HEADERS],[NPS_LENS.newsletterFeedbackSheet,NEWSLETTER_FEEDBACK_HEADERS],[NPS_LENS.newsletterEventSheet,NEWSLETTER_EVENT_HEADERS],[NPS_LENS.newsletterAuditSheet,NEWSLETTER_AUDIT_HEADERS],[NPS_LENS.activitySheet,ACTIVITY_HEADERS]]'))sheets.set(name,new Sheet(headers));
  env.PUBLICATION_HEADERS=['scope_key'];sheets.set('PUBLICACIONES_NPS',new Sheet(env.PUBLICATION_HEADERS));
  return {env,sheets,read,accepted,setUser:(value,isAdmin=false)=>{email=value;admin=isAdmin;},failAfter:n=>{failAt=n;},book};
}
const save=(r,overrides={})=>r.env.saveNewsletterRecipient({email:'one@bbva.com',audienceKey:'ar',language:'tr',...overrides},'grant');
const deliver=(r,mode='send')=>{save(r);if(mode==='send'){if(!r.env.getNewsletterWorkspace('scope-ar','grant').testVerified)r.env.testNewsletter('scope-ar','grant');return r.env.sendNewsletter('scope-ar','grant');}return r.env.testNewsletter('scope-ar','grant');};
test('legacy identity and additive schema, language and geography editing, authorization',()=>{
  const r=runtime(),sheet=r.sheets.get('DESTINATARIOS_NEWSLETTER');sheet.data[0]=sheet.data[0].slice(0,8);sheet.appendRow(['ar','BBVA Argentina','legacy@bbva.com',true,new Date(),'admin@bbva.com',new Date(),'admin@bbva.com']);
  const legacy=r.env._newsletterRecipients_()[0];assert.equal(legacy.language,'es');assert.equal(legacy.id,r.env._newsletterRecipients_()[0].id);
  r.env.setupNpsLensWebApp_('sheet','admin@bbva.com');assert.deepEqual(sheet.data[0].slice(8),['language','subscription_id']);assert.equal(sheet.data[1][2],'legacy@bbva.com');
  r.env.setupNpsLensWebApp_('sheet','admin@bbva.com');assert.equal(sheet.data.length,2);
  const a=save(r),b=save(r,{audienceKey:'mx',language:'en'});assert.notEqual(a.id,b.id);assert.equal(r.env._newsletterRecipients_('ar').length,2);
  assert.throws(()=>save(r,{id:a.id,audienceKey:'mx'}),/Ya existe/);assert.throws(()=>save(r,{language:'fr'}),/Idioma/);assert.throws(()=>save(r,{audienceKey:'unknown'}),/geografía/);
  assert.throws(()=>r.env.saveNewsletterRecipient({email:'evil@example.com',audienceKey:'ar'},'grant'),/correo válido/);
  r.setUser('other@bbva.com');assert.throws(()=>r.env.deleteMyNewsletter(a.id),/no disponible/);assert.throws(()=>r.env.saveMyNewsletter({id:a.id,audienceKey:'ar',language:'es'}),/no disponible/);assert.throws(()=>r.env.getAdminFeedback('grant'));
  r.setUser('one@bbva.com');const own=r.env.getMyNewsletter();assert.equal(own.recipients.length,2);r.env.deleteMyNewsletter(a.id);assert.equal(r.env.getMyNewsletter().recipients.length,1);
});
test('delivery only to selected geography; isolated edition URL, actual Spanish content and footer',()=>{
  const r=runtime();const a=save(r);save(r,{email:'two@bbva.com'});save(r,{email:'mx@bbva.com',audienceKey:'mx'});
  r.env.testNewsletter('scope-ar','grant');assert.equal(r.env.sendNewsletter('scope-ar','grant').sent,2);const sheet=r.sheets.get('NewsletterEnvios');assert.equal(sheet.data.length,4);const records=sheet.data.slice(2);assert.notEqual(records[0][0],records[1][0]);assert.equal(records[0][2],a.id);assert.ok(records.every(row=>row[4]==='ar'&&row[9]==='es'&&row[13]==='SENT'));
  for(let i=0;i<records.length;i++){const parts=r.accepted[i+1].split('\r\n\r\n');const mail=r.accepted[i+1];const encoded=[...mail.matchAll(/Content-Transfer-Encoding: base64\r\n\r\n([A-Za-z0-9+/=\r\n]+?)(?=\r\n--)/g)].map(match=>Buffer.from(match[1].replace(/\r\n/g,''),'base64').toString());assert.ok(encoded.some(html=>html.includes(records[i][0])&&html.includes('Gestiona tu suscripción')&&html.includes('feedback=positive')&&html.includes('Dar de baja')));assert.ok(!encoded.some(html=>html.includes(records[1-i][0])));assert.ok(parts.length>2);}
  r.setUser('other@bbva.com');assert.throws(()=>r.env.getMyNewsletterEdition(records[0][0]),/no disponible/);
  r.setUser('one@bbva.com');assert.equal(r.env.getMyNewsletterEdition(records[0][0]).scopeKey,'scope-ar');assert.equal(r.env.getMyNewsletter().history.length,1);
});
test('partial delivery does not expose a failed or unattempted edition',()=>{
  const r=runtime();save(r);save(r,{email:'two@bbva.com'});save(r,{email:'three@bbva.com'});r.env.testNewsletter('scope-ar','grant');r.failAfter(2);
  assert.throws(()=>r.env.sendNewsletter('scope-ar','grant'),/1 de 3/);
  const rows=r.sheets.get('NewsletterEnvios').data.slice(2);assert.deepEqual(rows.map(row=>row[13]),['SENT','SENDING','PENDING']);
  r.setUser('two@bbva.com');assert.throws(()=>r.env.getMyNewsletterEdition(rows[1][0]),/no disponible/);assert.equal(r.env.getMyNewsletter().history.length,0);
  assert.equal(r.sheets.get('HISTORICO_ENVIOS_NPS').data[2][8],'PARTIAL');
});
test('feedback is bound to the authenticated recipient; one rating per edition; state and delete',()=>{
  const r=runtime();deliver(r);const id=r.sheets.get('NewsletterEnvios').data[2][0];r.setUser('other@bbva.com');assert.throws(()=>r.env.saveNewsletterFeedback({edition:id,rating:'positive',comment:'hello'}),/no disponible/);
  r.setUser('one@bbva.com');assert.throws(()=>r.env.saveNewsletterFeedback({edition:id,rating:'invalid',comment:''}),/no válido/);assert.throws(()=>r.env.saveNewsletterFeedback({edition:id,rating:'positive',comment:'x'.repeat(1001)}),/no válido/);
  r.env.saveNewsletterFeedback({edition:id,rating:'positive',comment:'=1+1'});const sheet=r.sheets.get('NewsletterFeedback');assert.equal(sheet.data[1][4],"'=1+1");
  r.env.saveNewsletterFeedback({edition:id,rating:'negative',comment:'Observación'});assert.equal(sheet.data.length,2);assert.equal(sheet.data[1][3],'negative');
  const key=sheet.data[1][0];r.setUser('admin@bbva.com',true);r.env.setNewsletterFeedbackState({id:key,state:'atendido'},'grant');assert.equal(sheet.data[1][6],'atendido');
  r.setUser('one@bbva.com');r.env.saveNewsletterFeedback({edition:id,rating:'',comment:''});assert.equal(sheet.data.length,1);
});
test('edition events are deduplicated and unauthorized events excluded; adoption is for real delivery accesses',()=>{
  const r=runtime();deliver(r);deliver(r,'test');const deliveries=r.sheets.get('NewsletterEnvios').data.slice(1),id=deliveries[1][0],trial=deliveries[2][0];const event={edition:id,id:'session-1234567890-1',sessionId:'session-1234567890',name:'app_enter',view:'period-aggregates'};
  r.env._recordNewsletterEvents_([event,event],'one@bbva.com');r.env._recordNewsletterEvents_([{...event,id:'session-1234567890-2'}],'other@bbva.com');r.env._recordNewsletterEvents_([{...event,id:'session-1234567890-3',name:'presentation_open'}],'one@bbva.com');r.env._recordNewsletterEvents_([{...event,id:'session-1234567890-4',edition:trial}],'admin@bbva.com');
  assert.equal(r.sheets.get('NewsletterEventos').data.length,4);const usage=r.env.getNewsletterAdoption({},'grant');assert.equal(usage.adoptionUsers.length,1);assert.equal(usage.adoptionUsers[0].email,'one@bbva.com');assert.equal(usage.adoptionUsers[0].events,1);
  const group=r.env.getNewsletterAccess({},'grant').find(row=>row.edition===id);assert.equal(group.accesses,1);assert.equal(group.reads,1);assert.equal(group.exports,0);
});
test('UI and CSS use the same alternating month rule for both adoption views',()=>{
  const app=fs.readFileSync(path.join(root,'App.html'),'utf8'),css=fs.readFileSync(path.join(root,'DesignSystem.html'),'utf8');new vm.Script(app.replace(/^<script>\s*/,'').replace(/<\/script>\s*$/,''));assert.ok(app.indexOf("['feedback','Feedback']")<app.indexOf("['subscribers','Suscripciones']"));assert.match(app,/Number\(day\.date\.slice\(0,4\)\)\*12\+Number\(day\.date\.slice\(5,7\)\)/);assert.match(css,/\.activity-month-alternate \.activity-bars i\{background:var\(--chart-series-2\)\}/);assert.match(app,/data-rating-icon="positive"/);assert.match(app,/name="comment" rows="4" maxlength="1000"/);
});

test('a public viewer can create, edit and delete their own subscription without an admin grant',()=>{
  const r=runtime();r.setUser('reader@bbva.com');
  const initial=r.env.getMyNewsletter();assert.equal(initial.recipients.length,0);assert.equal(initial.geographies.length,2);
  const created=r.env.saveMyNewsletter({email:'spoofed@bbva.com',audienceKey:'ar',language:'en'});
  const row=r.env.getMyNewsletter().recipients[0];assert.equal(row.id,created.id);assert.equal(row.email,'reader@bbva.com');assert.equal(row.language,'en');assert.equal(Object.hasOwn(row,'row'),false);
  assert.throws(()=>r.env.saveMyNewsletter({id:row.id,audienceKey:'mx',language:'tr'}),/geografía/);
  r.env.saveMyNewsletter({id:row.id,audienceKey:'ar',language:'tr'});
  const edited=r.env.getMyNewsletter().recipients[0];assert.equal(edited.id,row.id);assert.equal(edited.audienceKey,'ar');assert.equal(edited.language,'tr');
  r.env.deleteMyNewsletter(row.id);assert.equal(r.env.getMyNewsletter().recipients.length,0);
});

test('adoption user filter selects the same events for chart, KPIs and users and isolates cache',()=>{
  const r=runtime(),now=new Date(Date.now()-1000),sheet=r.sheets.get('ACTIVIDAD_NPS_LENS');
  for(const [email,session] of [['one@bbva.com','one-session'],['two@bbva.com','two-session']])sheet.appendRow([now,email,session,'app_enter','insights','summary','period-aggregates',0,'ok','DESKTOP','v3.1.0']);
  const global=r.env.getUsageAnalytics('grant');assert.equal(global.adoptionUsers.length,2);assert.equal(global.adoptionTrend.at(-1).users,2);
  const one=r.env.getUsageAnalytics({email:'ONE@'},'grant');assert.equal(one.adoptionUsers.length,1);assert.equal(one.adoptionUsers[0].email,'one@bbva.com');assert.equal(one.adoptionTrend.at(-1).users,1);assert.equal(one.kpis.usersToday,1);assert.equal(one.tracking.rowsAnalyzed,1);
  const two=r.env.getUsageAnalytics({email:'two@'},'grant');assert.equal(two.adoptionUsers[0].email,'two@bbva.com');assert.equal(r.env.getUsageAnalytics('grant').adoptionUsers.length,2);
  r.setUser('reader@bbva.com');assert.throws(()=>r.env.getUsageAnalytics({email:'one@'},'grant'));
});


test('bulk send requires a real accepted test for the same scope, admin and report variant',()=>{
  const r=runtime();save(r);save(r,{audienceKey:'mx'});
  const workspace=scope=>r.env.getNewsletterWorkspace(scope,'grant');
  assert.equal(workspace('scope-ar').testVerified,false);
  assert.throws(()=>r.env.sendNewsletter('scope-ar','grant'),/primero una prueba/);
  assert.equal(r.accepted.length,0);
  r.failAfter(0);assert.throws(()=>r.env.testNewsletter('scope-ar','grant'),/0 de 1/);
  assert.equal(workspace('scope-ar').testVerified,false);
  r.failAfter(Infinity);r.env.testNewsletter('scope-ar','grant');
  assert.equal(workspace('scope-ar').testVerified,true);
  assert.equal(workspace('scope-ar').lastAttempt.status,'SENT');
  assert.equal(workspace('scope-mx').testVerified,false);
  assert.throws(()=>r.env.sendNewsletter('scope-mx','grant'),/primero una prueba/);
  r.setUser('other-admin@bbva.com',true);assert.equal(workspace('scope-ar').testVerified,false);
  assert.throws(()=>r.env.sendNewsletter('scope-ar','grant'),/primero una prueba/);
  r.setUser('admin@bbva.com',true);r.env._evolutionNpsVisible_=()=>false;
  assert.equal(workspace('scope-ar').testVerified,false);
  assert.throws(()=>r.env.sendNewsletter('scope-ar','grant'),/primero una prueba/);
  r.env.testNewsletter('scope-ar','grant');assert.equal(workspace('scope-ar').testVerified,true);
  assert.equal(r.env.sendNewsletter('scope-ar','grant').sent,1);
});


test('original feedback images are embedded without Drive configuration; missing artwork blocks delivery',()=>{
  const r=runtime();
  const images=r.env._newsletterFeedbackImages_();
  assert.equal(images.size,2);
  for(const [cid,file] of [['feedback-positive','thumbs-up-right.png'],['feedback-negative','thumbs-down-right.png']]){
    const expected=fs.readFileSync(path.join(__dirname,'../frontend/public/assets/brand',file));
    assert.deepEqual(Buffer.from(images.get(cid),'base64'),expected);
  }
  r.read("delete BRAND.newsletter_feedback_images['feedback-negative']");
  assert.throws(()=>r.env.testNewsletter('scope-ar','grant'),/Faltan los iconos corporativos/);
  assert.equal(r.accepted.length,0);
  assert.equal(r.sheets.get('HISTORICO_ENVIOS_NPS').data.length,1);
  assert.equal(r.sheets.get('NewsletterEnvios').data.length,1);
});
