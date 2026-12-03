// Newsletter operational data; independent of the immutable analytical snapshot.
const NEWSLETTER_DELIVERY_HEADERS = Object.freeze(['id','audit_id','subscription_id','email','audience_key','owner_support_company','scope_key','period','subject','language','mode','report_variant','sent_at','status']);
const NEWSLETTER_FEEDBACK_HEADERS = Object.freeze(['id','edition','email','rating','comment','at','state']);
const NEWSLETTER_EVENT_HEADERS = Object.freeze(['id','edition','email','session','event','destination','at']);
const NEWSLETTER_LANGUAGES = Object.freeze({es:'Español',en:'Inglés',tr:'Turco'});
function _newsletterId_(value) { return /^[a-f0-9-]{36}$/i.test(String(value||'')); }
function _newsletterDigest_(value) { return Utilities.base64EncodeWebSafe(Utilities.computeDigest(Utilities.DigestAlgorithm.SHA_256,value)).replace(/=+$/g,''); }
function _newsletterDate_(value) { const date=new Date(value);return Number.isFinite(date.getTime())?date.toISOString():''; }
function _newsletterCell_(value) { return /^[=+\-@]/.test(String(value))?"'"+value:String(value); }
function _newsletterRows_(name,headers,limit) {
  const sheet=_sheet_(name),last=sheet.getLastRow(),count=Math.min(Math.max(0,last-1),limit||NPS_LENS.maxActivityRows);
  return count?sheet.getRange(last-count+1,1,count,headers.length).getValues().map((row,i)=>Object.assign({row:last-count+1+i},Object.fromEntries(headers.map((key,j)=>[key,row[j]])))):[];
}
function _newsletterFind_(name,headers,id) {
  const sheet=_sheet_(name),last=sheet.getLastRow();if(last<2)return null;
  const cell=sheet.getRange(2,1,last-1,1).createTextFinder(String(id)).matchEntireCell(true).findNext();
  if(!cell)return null;
  const row=cell.getRow(),values=sheet.getRange(row,1,1,headers.length).getValues()[0];
  return Object.assign({row},Object.fromEntries(headers.map((key,i)=>[key,values[i]])));
}
function _newsletterLocked_(callback) {const lock=LockService.getScriptLock();lock.waitLock(5000);try{return callback();}finally{lock.releaseLock();}}
function _newsletterOptions_() {
  const audiences=new Map();
  _publicationRows_().filter(_selectablePublication_).forEach(item=>audiences.set(item.audienceKey,{key:item.audienceKey,name:item.ownerSupportCompany}));
  return [...audiences.values()].sort((a,b)=>a.name.localeCompare(b.name));
}
function _newsletterDeliveryRows_(){return _newsletterRows_(NPS_LENS.newsletterDeliverySheet,NEWSLETTER_DELIVERY_HEADERS);}
function _newsletterDeliveryDTO_(row){return {id:String(row.id),subscriptionId:String(row.subscription_id),email:String(row.email),owner:String(row.owner_support_company),scopeKey:String(row.scope_key),period:String(row.period),subject:String(row.subject),language:String(row.language),mode:String(row.mode),variant:String(row.report_variant),at:_newsletterDate_(row.sent_at),status:String(row.status)};}
function _newsletterSubscriptionDTOs_(items,deliveries){
  const latest=new Map();deliveries.filter(row=>row.mode==='send').forEach(row=>latest.set(String(row.subscription_id),row));
  return items.map(item=>({...item,row:undefined,ultimaEntrega:latest.has(item.id)&&latest.get(item.id).email===item.email?_newsletterDeliveryDTO_(latest.get(item.id)):null}));
}
function getMyNewsletter(){const viewer=_viewer_();_assertViewer_(viewer);const history=_newsletterDeliveryRows_().filter(row=>row.email===viewer.email&&row.mode==='send'&&row.status==='SENT');return {email:viewer.email,geographies:_newsletterOptions_(),recipients:_newsletterSubscriptionDTOs_(_newsletterRecipients_().filter(item=>item.email===viewer.email),history),history:history.slice(-300).reverse().map(_newsletterDeliveryDTO_)};}
function saveMyNewsletter(payload){const viewer=_viewer_();_assertViewer_(viewer);return _saveNewsletterSubscription_({...payload,email:viewer.email},viewer,false);}
function deleteMyNewsletter(id){const viewer=_viewer_();_assertViewer_(viewer);return _deleteNewsletterSubscription_(id,viewer,false);}
function deleteNewsletterRecipient(id,adminContext){const viewer=_viewer_();_assertAdminContext_(viewer,adminContext);return _deleteNewsletterSubscription_(id,viewer,true);}
function _deleteNewsletterSubscription_(id,viewer,admin){return _newsletterLocked_(()=>{const existing=_newsletterRecipients_().find(item=>item.id===id);if(!existing||(!admin&&existing.email!==viewer.email))throw new Error('Suscripción no disponible.');_sheet_(NPS_LENS.recipientsSheet).deleteRow(existing.row);return {deleted:true};});}
function _saveNewsletterSubscription_(payload,viewer,admin){
  const email=String(payload?.email||'').trim().toLowerCase();
  if(email.length>180||!/^[a-z0-9.!#$%&'*+/=?^_`{|}~-]+@[^\s@]+$/i.test(email)||!email.endsWith('@'+NPS_LENS.domain)||/^[=+\-@]/.test(email))throw new Error('Indica un correo válido del dominio BBVA.');
  if(!admin&&email!==viewer.email)throw new Error('Suscripción no disponible.');
  const language=String(payload?.language||'es');if(!Object.prototype.hasOwnProperty.call(NEWSLETTER_LANGUAGES,language))throw new Error('Idioma no válido.');
  const audienceKey=String(payload?.audienceKey||'');
  const geography=_newsletterOptions_().find(item=>item.key===audienceKey);
  if(!geography)throw new Error('Selecciona una geografía publicada.');
  return _newsletterLocked_(()=>{
    const sheet=_sheet_(NPS_LENS.recipientsSheet),items=_newsletterRecipients_(),id=String(payload?.id||'');
    const existing=id?items.find(item=>item.id===id):items.find(item=>item.email===email&&item.audienceKey===audienceKey);
    if(id&&(!existing||(!admin&&existing.email!==viewer.email)))throw new Error('Suscripción no disponible.');
    if(items.some(item=>item.email===email&&item.audienceKey===audienceKey&&item.id!==existing?.id))throw new Error('Ya existe una suscripción para este correo y geografía.');
    const now=new Date(),stableId=existing?.id||Utilities.getUuid(),active=payload?.active!==false;
    if(existing){const created=sheet.getRange(existing.row,5,1,2).getValues()[0];sheet.getRange(existing.row,1,1,NEWSLETTER_RECIPIENT_HEADERS.length).setValues([[audienceKey,geography.name,email,active,created[0],created[1],now,viewer.email,language,stableId]]);}
    else sheet.appendRow([audienceKey,geography.name,email,active,now,viewer.email,now,viewer.email,language,stableId]);
    return {id:stableId,email,active,language,audienceKey};
  });
}
function _newsletterEdition_(id,email){
  if(!_newsletterId_(id))throw new Error('Edición de newsletter no disponible.');
  const row=_newsletterFind_(NPS_LENS.newsletterDeliverySheet,NEWSLETTER_DELIVERY_HEADERS,id);
  if(!row||row.email!==email||row.status!=='SENT')throw new Error('Edición de newsletter no disponible.');return row;
}
function getMyNewsletterEdition(id){const viewer=_viewer_();_assertViewer_(viewer);const row=_newsletterEdition_(id,viewer.email);const publication=_publicationByKey_(row.scope_key);let summary=null;if(publication?.newsletterInsight){const insight=_publishedNewsletterInsight_(row.scope_key),visible=row.report_variant==='full';summary={headline:visible?String(insight.headline||''):'',lead:visible?String(insight.lead||''):'',scorecard:visible?insight.scorecard||[]:[],signals:(insight.signals||[]).map(item=>({label:item.label,reason:item.reason}))};}return {..._newsletterDeliveryDTO_(row),feedback:_newsletterFeedback_(id,viewer.email),summary};}
function _newsletterFeedback_(id,email){const row=_newsletterFind_(NPS_LENS.newsletterFeedbackSheet,NEWSLETTER_FEEDBACK_HEADERS,_newsletterDigest_(id+'|'+email));return row?{rating:String(row.rating),comment:String(row.comment)}:null;}
function saveNewsletterFeedback(input){
  const viewer=_viewer_();_assertViewer_(viewer);_newsletterEdition_(input?.edition,viewer.email);
  if(!['positive','negative',''].includes(input.rating)||typeof input.comment!=='string'||input.comment.length>1000)throw new Error('Valoración o comentario no válido.');
  return _newsletterLocked_(()=>{const id=_newsletterDigest_(input.edition+'|'+viewer.email),sheet=_sheet_(NPS_LENS.newsletterFeedbackSheet),existing=_newsletterFind_(NPS_LENS.newsletterFeedbackSheet,NEWSLETTER_FEEDBACK_HEADERS,id),comment=input.comment.trim().replace(/\u0000/g,'');
    if(!input.rating&&!comment){if(existing)sheet.deleteRow(existing.row);return {feedback:null};}
    const values=[id,input.edition,viewer.email,input.rating,_newsletterCell_(comment),new Date(),'pendiente'];
    if(existing)sheet.getRange(existing.row,1,1,values.length).setValues([values]);else sheet.appendRow(values);
    return {feedback:{rating:input.rating,comment}};
  });
}
function setNewsletterFeedbackState(input,adminContext){const viewer=_viewer_();_assertAdminContext_(viewer,adminContext);if(!['pendiente','atendido'].includes(input?.state))throw new Error('Estado de seguimiento no válido.');return _newsletterLocked_(()=>{const row=_newsletterFind_(NPS_LENS.newsletterFeedbackSheet,NEWSLETTER_FEEDBACK_HEADERS,input.id);if(!row)throw new Error('Valoración no disponible.');_sheet_(NPS_LENS.newsletterFeedbackSheet).getRange(row.row,7).setValue(input.state);return {saved:true};});}
function getAdminFeedback(adminContext){const viewer=_viewer_();_assertAdminContext_(viewer,adminContext);const editions=new Map(_newsletterDeliveryRows_().map(row=>[row.id,row]));return _newsletterRows_(NPS_LENS.newsletterFeedbackSheet,NEWSLETTER_FEEDBACK_HEADERS).reverse().map(row=>({id:String(row.id),edition:String(row.edition),email:String(row.email),rating:String(row.rating),comment:String(row.comment),at:_newsletterDate_(row.at),state:String(row.state),delivery:editions.has(row.edition)?_newsletterDeliveryDTO_(editions.get(row.edition)):null}));}
function _recordNewsletterEvents_(batch,email){
  const attributed=batch.filter(event=>event.edition&&['app_enter','view','presentation_open'].includes(event.name));if(!attributed.length)return;
  const eventSheet=_sheet_(NPS_LENS.newsletterEventSheet),last=eventSheet.getLastRow(),count=Math.min(Math.max(0,last-1),NPS_LENS.maxActivityRows);
  const editions=new Map(),known=new Set(count?eventSheet.getRange(last-count+1,1,count,1).getValues().map(row=>String(row[0])):[]),values=[];
  const names={app_enter:'acceso',view:'vista',presentation_open:'lectura'};
  for(const event of attributed){
    if(!/^[a-z0-9-]{16,80}$/i.test(String(event.id||''))||!/^[a-z0-9-]{16,80}$/i.test(String(event.sessionId||''))||known.has(event.id))continue;
    if(!editions.has(event.edition)){try{editions.set(event.edition,_newsletterEdition_(event.edition,email));}catch(error){editions.set(event.edition,null);}}
    if(!editions.get(event.edition))continue;
    const destination=event.name==='presentation_open'?'Informes':String(event.view||'');
    if(!['Informes','period-aggregates','daily','volume-mix','cohorts','topics','gaps','situation','entity-summary','scenarios'].includes(destination))continue;
    known.add(event.id);values.push([event.id,event.edition,email,event.sessionId,names[event.name],destination,new Date()]);
  }
  if(values.length){const sheet=_sheet_(NPS_LENS.newsletterEventSheet);sheet.getRange(sheet.getLastRow()+1,1,values.length,NEWSLETTER_EVENT_HEADERS.length).setValues(values);const excess=sheet.getLastRow()-1-NPS_LENS.maxActivityRows;if(excess>0)sheet.deleteRows(2,excess);}
}
function _newsletterAccessSelection_(query,accessOnly){
  const editions=new Map(_newsletterDeliveryRows_().map(row=>[row.id,row]));
  const retained=_newsletterRows_(NPS_LENS.newsletterEventSheet,NEWSLETTER_EVENT_HEADERS),timezone=Session.getScriptTimeZone();
  const events=retained.filter(row=>editions.has(row.edition)&&(!accessOnly||row.event==='acceso'&&editions.get(row.edition).mode==='send'));
  const scopes=new Map(),periods=new Set();events.forEach(row=>{const delivery=editions.get(row.edition);scopes.set(String(delivery.scope_key),String(delivery.subject));periods.add(String(delivery.period));});
  const email=String(query?.email||'').trim().toLowerCase(),scope=String(query?.scopeKey||''),period=String(query?.period||''),start=String(query?.start||''),end=String(query?.end||'');
  const selected=events.filter(row=>{const delivery=editions.get(row.edition),at=new Date(row.at);if(!Number.isFinite(at.getTime()))return false;const day=_npsUsageDateKey_(at,timezone);return (!email||String(row.email).includes(email))&&(!scope||delivery.scope_key===scope)&&(!period||delivery.period===period)&&(!start||day>=start)&&(!end||day<=end);});
  return {editions,selected,options:{scopes:[...scopes].map(([key,label])=>({key,label})),periods:[...periods].sort()},truncated:retained.length===NPS_LENS.maxActivityRows};
}
function getNewsletterAdoption(query,adminContext){const viewer=_viewer_();_assertAdminContext_(viewer,adminContext);const data=_newsletterAccessSelection_(query,true),now=new Date(),normalized=data.selected.map(row=>[new Date(row.at),String(row.email),String(row.session),'ENTER',String(row.destination),'','','UNKNOWN']);const usage=_buildNpsUsageAnalytics_(normalized,Session.getScriptTimeZone(),now,{truncated:data.truncated,coverageStart:data.selected.length?_newsletterDate_(data.selected[0].at):'',rowsAnalyzed:data.selected.length});return {generatedAt:usage.generatedAt,adoptionUsers:usage.adoptionUsers,adoptionTrend:usage.adoptionTrend,tracking:usage.tracking,options:data.options};}
function getNewsletterAccess(query,adminContext){const viewer=_viewer_();_assertAdminContext_(viewer,adminContext);const data=_newsletterAccessSelection_(query,false),groups=new Map();for(const row of data.selected){const delivery=data.editions.get(row.edition);if(!groups.has(row.edition))groups.set(row.edition,{edition:String(row.edition),email:String(row.email),subject:String(delivery.subject),period:String(delivery.period),owner:String(delivery.owner_support_company),at:_newsletterDate_(delivery.sent_at),accesses:0,reads:0,exports:0});const group=groups.get(row.edition);if(row.event==='acceso')group.accesses++;else if(row.event==='lectura')group.reads++;else if(row.event==='exportacion')group.exports++;}return [...groups.values()].sort((a,b)=>b.at.localeCompare(a.at)).slice(0,1000);}
function getNewsletterDeliveryLog(adminContext){const viewer=_viewer_();_assertAdminContext_(viewer,adminContext);return _newsletterDeliveryRows_().slice(-1000).reverse().map(_newsletterDeliveryDTO_);}

// Port of News Radar newsletterVisualAsset_: configured PNGs and bounded cache chunks.
function _newsletterFeedbackImages_(){
  const images=new Map();let configured={};try{configured=JSON.parse(_property_('NEWSLETTER_VISUAL_ASSETS')||'{}');}catch(error){return images;}
  for(const name of ['feedback-positive','feedback-negative']){
    try{const fileId=String(configured[name]||'');if(!/^[\w-]{20,100}$/.test(fileId))continue;
      const cache=CacheService.getScriptCache(),key=_cacheKey_('newsletter-visual-'+name+'-'+fileId),stored=cache.getAll([key+'-count',...Array.from({length:5},(_,i)=>key+'-'+i)]),chunks=Number(stored[key+'-count']||0);let data='';
      if(chunks>0&&chunks<=5){const parts=Array.from({length:chunks},(_,i)=>stored[key+'-'+i]);if(parts.every(part=>typeof part==='string'&&part.length))data=parts.join('');}
      if(!data){const blob=DriveApp.getFileById(fileId).getBlob();if(blob.getContentType()!=='image/png')continue;const bytes=blob.getBytes();if(!bytes.length||bytes.length>200000)continue;data=Utilities.base64Encode(bytes);const parts=data.match(/.{1,80000}/g)||[];if(parts.length<=5){const values={[key+'-count']:String(parts.length)};parts.forEach((part,i)=>values[key+'-'+i]=part);cache.putAll(values,21600);}}
      images.set(name,data);
    }catch(error){} // The original News Radar text fallback is used if PNG is unavailable.
  }return images;
}
function _newsletterFooter_(editionLink,delivery,images){
  const base=ScriptApp.getService().getUrl(),manage=base+'?view=subscriptions',unsubscribe=manage+(delivery.subscriptionId?'&unsubscribe='+encodeURIComponent(delivery.subscriptionId):''),e=_newsletterEscape_;
  // News Radar newsletter.css tokens resolved to inline CSS for email clients.
  const management='<p class="newsletter-meta newsletter-management" style="margin:24px 0"><a href="'+e(manage)+'">Gestiona tu suscripción</a> · <a href="'+e(unsubscribe)+'">Dar de baja</a></p>';
  const brand='<table role="presentation" class="newsletter-brand" width="100%" style="border-top:1px solid #e2e6ea;font-size:12px;margin-top:24px"><tr><td class="newsletter-brand-logo" style="width:80px;padding:24px 8px;vertical-align:middle;background-color:#fff"><img src="cid:bia-logo" width="80" alt="bIA · Banca Inteligente y Autónoma"></td><td class="newsletter-brand-cell" style="padding:24px 16px;line-height:24px;vertical-align:middle">Impulsado por<br><strong>Banca Inteligente y Autónoma</strong><br>BBVA · Banca de Empresas e Instituciones</td></tr></table>';
  const feedback='<table role="presentation" class="newsletter-feedback" width="100%" style="margin-top:16px;background-color:#f7f8f8"><tr><td class="newsletter-feedback-cell" style="text-align:center;padding:16px;background-color:#f7f8f8"><p>¿Te ha resultado útil?</p><p>'+['positive','negative'].map(value=>{const name='feedback-'+value,alt=value==='positive'?'Útil':'Mejorable';return '<a class="newsletter-feedback-cta" aria-label="'+alt+'" href="'+e(editionLink+'&feedback='+value)+'" style="display:inline-block;min-width:64px;padding:16px;border:1px solid #e2e6ea;border-radius:8px;font-weight:700;line-height:24px;background-color:#fff;color:#001391;text-decoration:none">'+(images?.has(name)?'<img class="newsletter-feedback-icon" src="cid:'+name+'" width="32" height="32" alt="'+alt+'" style="display:inline-block;vertical-align:middle;max-width:32px;max-height:32px">':alt)+'</a>';}).join(' ')+'</p></td></tr></table>';
  return management+brand+feedback;
}
