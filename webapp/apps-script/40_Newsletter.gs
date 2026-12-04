const NEWSLETTER_RECIPIENT_HEADERS = Object.freeze([
  'audience_key', 'owner_support_company', 'email', 'active', 'created_at', 'created_by', 'updated_at', 'updated_by', 'language', 'subscription_id'
]);

function _newsletterRecipients_(audienceKey) {
  const sheet = _sheet_(NPS_LENS.recipientsSheet);
  if (sheet.getLastRow() <= 1) return [];
  return sheet.getRange(2, 1, sheet.getLastRow() - 1, NEWSLETTER_RECIPIENT_HEADERS.length).getValues()
    .map((row, index) => ({row:index+2,audienceKey:String(row[0]),ownerSupportCompany:String(row[1]),email:String(row[2]||'').toLowerCase(),active:row[3]===true,language:Object.prototype.hasOwnProperty.call(NEWSLETTER_LANGUAGES,String(row[8]))?String(row[8]):'es',id:String(row[9]||_newsletterDigest_(String(row[0])+'|'+String(row[2]||'').toLowerCase()))}))
    .filter(item => !audienceKey || item.audienceKey === audienceKey);
}

function _newsletterSenderIdentity_(forceRefresh) {
  const requested = NPS_LENS.newsletterFrom.toLowerCase();
  const executor = String(Session.getEffectiveUser().getEmail() || '').trim().toLowerCase();
  const cache = CacheService.getScriptCache();
  const cacheKey = _cacheKey_('newsletter-sender');
  if (forceRefresh === true) cache.remove(cacheKey);
  else {
    const stored = cache.get(cacheKey);
    if (stored) {
      try { return JSON.parse(stored); } catch (error) { cache.remove(cacheKey); }
    }
  }
  let response;
  try {
    response = Gmail.Users.Settings.SendAs.list('me');
  } catch (error) {
    const unavailable = {requested, effective: '', name: NPS_LENS.newsletterSenderName,
      executor, ready: false, verificationStatus: 'unavailable',
      message: 'Autoriza el servicio de Gmail y vuelve a validar el buzón corporativo.'};
    cache.put(cacheKey, JSON.stringify(unavailable), 15);
    return unavailable;
  }
  const sendAs = (response.sendAs || []).find(item =>
    String(item.sendAsEmail || '').trim().toLowerCase() === requested);
  const verificationStatus = String(sendAs && sendAs.verificationStatus || 'not-configured').toLowerCase();
  const ready = Boolean(sendAs) && verificationStatus === 'accepted';
  const identity = {requested, effective: ready ? requested : '', name: NPS_LENS.newsletterSenderName,
    executor, ready, verificationStatus,
    message: ready ? 'Buzón corporativo preparado.' :
      'Añade y verifica este buzón en Gmail > Configuración > Cuentas > Enviar correo como.'};
  cache.put(cacheKey, JSON.stringify(identity), ready ? 300 : 15);
  return identity;
}

function revalidateNewsletterSender(adminContext) {
  const viewer = _viewer_();
  _assertAdminContext_(viewer, adminContext);
  return _newsletterSenderIdentity_(true);
}

function getNewsletterWorkspace(scopeKey, adminContext) {
  const viewer=_viewer_();_assertAdminContext_(viewer,adminContext);
  return _newsletterWorkspace_(scopeKey?_publicationByKey_(scopeKey):_selectedPublication_(),viewer.email);
}
function _newsletterWorkspace_(publication, email) {
  if (!publication) return {subject:'Importa un ámbito para construir el asunto',scope:null,
    recipients:_newsletterSubscriptionDTOs_(_newsletterRecipients_(),_newsletterDeliveryRows_()),geographies:_newsletterOptions_(),activeCount:0,testVerified:false,lastAttempt:null,presentationUrl:'',sender:_newsletterSenderIdentity_(false)};
  const recipients = _newsletterRecipients_(),visible=_evolutionNpsVisible_();
  return {
    subject: _newsletterSubject_(publication),
    scope: {scopeKey:publication.scopeKey,audienceKey:publication.audienceKey,ownerSupportCompany:publication.ownerSupportCompany,year:publication.year,month:publication.month},
    recipients: _newsletterSubscriptionDTOs_(recipients,_newsletterDeliveryRows_()),
    geographies: _newsletterOptions_(),
    activeCount: recipients.filter(item => item.active && item.audienceKey===publication.audienceKey).length,
    ..._newsletterScopeAudit_(publication.scopeKey,email,visible),
    presentationUrl: _reportUrl_(publication.scopeKey,visible),
    sender: _newsletterSenderIdentity_(false)
  };
}

function _newsletterSubject_(publication) {
  const monthNames = {'01':'Enero','02':'Febrero','03':'Marzo','04':'Abril','05':'Mayo','06':'Junio','07':'Julio','08':'Agosto','09':'Septiembre','10':'Octubre','11':'Noviembre','12':'Diciembre'};
  return BRAND.newsletter_prefix + ' NPS e incidencias relacionadas - ' + publication.ownerSupportCompany +
    ' - NPS ' + _surveyLabel_(publication.surveyType) + ' / ' + (publication.taxonomyChannel||'Todos') + ' - ' + publication.year + ' ' + (monthNames[publication.month] || publication.month) + ' - ' + publication.causalMethodLabel;
}

function saveNewsletterRecipient(payload, adminContext) {
  const viewer=_viewer_();_assertAdminContext_(viewer,adminContext);
  const publication=payload?.scopeKey?_publicationByKey_(payload.scopeKey):null;
  return _saveNewsletterSubscription_({...payload,audienceKey:payload?.audienceKey||publication?.audienceKey},viewer,true);
}

function _newsletterInsight_(edition) {
  const insight = edition && edition.newsletter;
  if (!insight || !Array.isArray(insight.scorecard) || !Array.isArray(insight.quotes) || !Array.isArray(insight.signals)) {
    throw new Error('La edición no contiene el modelo editorial de newsletter. Genérala de nuevo desde EDC NPS Lens.');
  }
  return insight;
}

function _newsletterEscape_(value) {
  return String(value == null ? '' : value).replace(/[&<>"']/g, character => ({
    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'
  })[character]);
}

function _publishedNewsletterInsight_(scopeKey) {
  const publication = _publicationByKey_(scopeKey);
  if (!publication || !publication.newsletterInsight) throw new Error('El ámbito no contiene el insight de newsletter. Vuelve a importarlo.');
  try { return {...JSON.parse(publication.newsletterInsight),survey_type:publication.surveyType,taxonomy_channel:publication.taxonomyChannel}; }
  catch (error) { throw new Error('El insight de newsletter no es válido. Vuelve a importar el ámbito.'); }
}

function _newsletterContent_(insight, visible) {
  return visible ? insight : {headline:'',lead:'',scorecard:[]};
}

function _newsletterHtml_(insight, reportUrl, scopeKey, showEvolutionNps, ownerSupportCompany, delivery, images) {
  const webUrl = ScriptApp.getService().getUrl() + '?source=newsletter&scope=' + encodeURIComponent(scopeKey) + (delivery?'&edition='+encodeURIComponent(delivery.id):'');
  const e = _newsletterEscape_;
  if ((insight.signals || []).some(item => !item.reason_color)) {
    throw new Error('Regenera la publicación desde EDC NPS Lens e importa el ZIP actualizado: faltan los colores NPS de la newsletter.');
  }
  const content = _newsletterContent_(insight, showEvolutionNps);
  const scorecard = (content.scorecard || []).map(item => '<td class="metric-cell" width="20%" valign="top" style="padding:12px 9px;border-top:3px solid #85C8FF;background:#F7F8F8;overflow-wrap:anywhere"><small style="color:#52627A;text-transform:uppercase">' + e(item.label) + '</small><br><b style="font:700 23px Georgia,serif;color:#001391">' + e(item.value) + '</b><br><small style="color:#52627A">' + e(item.delta) + '</small></td>').join('');
  const metrics = scorecard ? '<table class="metric-table" role="presentation" width="100%" cellspacing="6"><tr>' + scorecard + '</tr></table>' : '';
  const quotes = (insight.quotes || []).slice(0,2).map(text => '<td class="quote-cell" width="50%" valign="top" style="padding:14px;background:#EAF3FA;border-left:3px solid #2DCCCD;font:italic 16px Georgia,serif;overflow-wrap:anywhere">“' + e(text) + '”</td>').join('');
  const signals = (insight.signals || []).map(item => '<tr><td style="padding:10px 0;border-bottom:1px solid #D3D8E0"><b style="color:#070E46">' + e(item.label) + '</b><br><span style="color:' + e(item.reason_color) + ';-webkit-text-fill-color:' + e(item.reason_color) + '">' + e(item.reason) + '</span></td></tr>').join('');
  const headline = content.headline ? '<h2 class="email-headline" style="font:700 31px Georgia,serif;color:#070E46;margin:10px 0">' + e(content.headline) + '</h2><p style="line-height:1.55">' + e(content.lead) + '</p>' : '';
  const reportButton = reportUrl ? '<a href="' + reportUrl + '" style="display:inline-block;background:#001391;color:#fff;padding:13px 18px;text-decoration:none;font-weight:bold">Ver análisis completo</a> ' : '';
  const mobileCss = '<style>' + BRAND.email_dark_css + 'body{margin:0!important;padding:0!important;width:100%!important;background:#F4F6F8}td,th,p,h1,h2,div,a{overflow-wrap:anywhere;word-break:normal}img{max-width:100%;height:auto}@media only screen and (max-width:600px){.email-shell-padding{padding:0!important}.email-card{width:100%!important;max-width:100%!important}.email-hero{padding:24px 20px!important}.email-body{padding:24px 18px!important}.email-title{font-size:34px!important;line-height:1.05!important}.email-headline{font-size:27px!important;line-height:1.12!important}.metric-table,.metric-table tbody,.metric-table tr,.quote-table,.quote-table tbody,.quote-table tr{display:block!important;width:100%!important;box-sizing:border-box!important}.metric-table,.quote-table{border-spacing:0 8px!important}.metric-cell,.quote-cell{display:block!important;width:auto!important;margin:0 0 8px!important}.email-actions a{display:block!important;margin:8px 0!important;text-align:center!important}.email-body>table{max-width:100%!important}}</style>';
  return '<!doctype html><html lang="es"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">' + BRAND.email_light_meta + mobileCss + '</head><body class="nps-newsletter"><table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="width:100%;background:#F4F6F8"><tr><td class="email-shell-padding" align="center" style="padding:24px 10px"><table class="email-card" role="presentation" width="680" cellspacing="0" cellpadding="0" style="width:100%;max-width:680px;background:#fff"><tr><td class="email-hero" bgcolor="' + BRAND.email_hero_color + '" style="' + BRAND.email_hero_style + 'padding:34px 38px">' + BRAND.email_hero_text_open + BRAND.email_corporate_heading + '<h1 class="email-title" style="font:700 42px Georgia,serif;margin:22px 0 5px">' + e(insight.product) + '</h1><div>' + e(insight.promise) + '</div>' + BRAND.email_hero_text_close + '</td></tr><tr><td class="email-body" style="padding:32px 38px">' +
    '<small style="color:#004481;text-transform:uppercase">' + e(ownerSupportCompany) + ' · NPS ' + e(_surveyLabel_(insight.survey_type)) + ' · ' + e(insight.taxonomy_channel||'Todos') + ' · ' + e(insight.period) + '</small>' + headline + metrics +
    '<h2 style="font:700 26px Georgia,serif;color:#070E46;margin-top:30px">La voz del cliente</h2><table class="quote-table" role="presentation" width="100%" cellspacing="8"><tr>' + quotes + '</tr></table>' +
    '<h2 style="font:700 26px Georgia,serif;color:#070E46;margin-top:30px">' + e(insight.signals_title) + '</h2><p style="font-size:12px;line-height:1.5;color:#52627A">' + e(insight.signals_basis) + '</p><table role="presentation" width="100%">' + signals + '</table>' +
    '<p class="email-actions" style="margin-top:30px;padding-top:22px;border-top:1px solid #D3D8E0">' + reportButton + '<a href="' + webUrl + '" style="display:inline-block;background:#004481;color:#fff;padding:13px 18px;text-decoration:none;font-weight:bold">Explorar EDC NPS Lens</a></p>' + (delivery?_newsletterFooter_(webUrl,delivery,images):BRAND.email_signature) + '</td></tr></table></td></tr></table></body></html>';
}

function _newsletterPlain_(insight, reportUrl, scopeKey, showEvolutionNps, ownerSupportCompany, delivery) {
  const content = _newsletterContent_(insight, showEvolutionNps);
  const lines = [insight.brand, insight.product, insight.promise, ownerSupportCompany + " · NPS " + _surveyLabel_(insight.survey_type) + " · " + (insight.taxonomy_channel||"Todos") + " · " + insight.period, '', BRAND.initiative_credit + ' ' + BRAND.initiative + ' · ' + BRAND.initiative_name];
  if (content.headline) lines.push('', content.headline, content.lead);
  if ((content.scorecard || []).length) lines.push('', 'INDICADORES');
  (content.scorecard || []).forEach(item => lines.push(item.label + ': ' + item.value + (item.delta ? ' (' + item.delta + ')' : '')));
  lines.push('', 'LA VOZ DEL CLIENTE'); (insight.quotes || []).slice(0,2).forEach(text => lines.push('• “' + text + '”'));
  lines.push('', insight.signals_title, insight.signals_basis); (insight.signals || []).forEach(item => lines.push('• ' + item.label + (item.reason ? ': ' + item.reason : '')));
  if (reportUrl) lines.push('Ver análisis completo: ' + reportUrl);
  lines.push('Explorar EDC NPS Lens: ' + ScriptApp.getService().getUrl() + '?source=newsletter&scope=' + encodeURIComponent(scopeKey));
  if(delivery){const base=ScriptApp.getService().getUrl(),link=base+'?source=newsletter&scope='+encodeURIComponent(scopeKey)+'&edition='+encodeURIComponent(delivery.id);lines[lines.length-1]='Explorar EDC NPS Lens: '+link;lines.push('Gestiona tu suscripción: '+base+'?view=subscriptions','Dar de baja: '+base+'?view=subscriptions'+(delivery.subscriptionId?'&unsubscribe='+encodeURIComponent(delivery.subscriptionId):''),'Útil: '+link+'&feedback=positive','Mejorable: '+link+'&feedback=negative');}
  return lines.filter(value => value !== null && value !== undefined).join('\n');
}

function _newsletterEncodedHeader_(value) {
  return '=?UTF-8?B?' + Utilities.base64Encode(String(value || ''), Utilities.Charset.UTF_8) + '?=';
}

function _newsletterMimeText_(value) {
  const encoded = Utilities.base64Encode(String(value || ''), Utilities.Charset.UTF_8);
  return (encoded.match(/.{1,76}/g) || ['']).join('\r\n');
}

function _newsletterMimeMessage_(recipient, subject, html, plain, sender, images) {
  const token = Utilities.getUuid().replace(/-/g, '');
  const boundary = 'nps_lens_' + token;
  const related = boundary + '_related';
  const crlf = '\r\n';
  const mime = [
    'From: ' + _newsletterEncodedHeader_(NPS_LENS.newsletterSenderName) + ' <' + sender.effective + '>',
    'Reply-To: ' + sender.effective,
    'To: ' + recipient,
    'Subject: ' + _newsletterEncodedHeader_(subject),
    'Date: ' + new Date().toUTCString(),
    'Message-ID: <' + token + '@nps-lens.bbva.com>',
    'X-NPS-Lens-Version: ' + NPS_LENS.version,
    'MIME-Version: 1.0',
    'Content-Type: multipart/alternative; boundary="' + boundary + '"', '',
    '--' + boundary, 'Content-Type: text/plain; charset="UTF-8"',
    'Content-Transfer-Encoding: base64', '', _newsletterMimeText_(plain),
    '--' + boundary, 'Content-Type: multipart/related; boundary="' + related + '"', '',
    '--' + related, 'Content-Type: text/html; charset="UTF-8"',
    'Content-Transfer-Encoding: base64', '', _newsletterMimeText_(html),
    '--' + related, 'Content-Type: image/png',
    'Content-ID: <bia-logo>', 'Content-Disposition: inline; filename="bia.png"',
    'Content-Transfer-Encoding: base64', '', BRAND.initiative_logo.match(/.{1,76}/g).join(crlf),
    ...Array.from(images||[]).flatMap(([name,data])=>['--'+related,'Content-Type: image/png','Content-ID: <'+name+'>','Content-Disposition: inline; filename="'+name+'.png"','Content-Transfer-Encoding: base64','',data.match(/.{1,76}/g).join(crlf)]),
    '--' + related + '--',
    '--' + boundary + '--', ''
  ].join(crlf);
  return Utilities.base64EncodeWebSafe(mime, Utilities.Charset.UTF_8).replace(/=+$/g, '');
}

function _sendNewsletterTo_(recipients, subject, publication, mode, viewer, showEvolutionNps = _evolutionNpsVisible_()) {
  const reportUrl = _reportUrl_(publication.scopeKey, showEvolutionNps);
  if (!reportUrl) throw new Error('Publica primero una edición con su presentación nativa.');
  const sender = _newsletterSenderIdentity_(true);
  if (!sender.ready) throw new Error('El remitente corporativo ' + sender.requested +
    ' no está aceptado para ' + (sender.executor || 'el propietario del despliegue') +
    ' (' + sender.verificationStatus + '). ' + sender.message);
  const insight = _publishedNewsletterInsight_(publication.scopeKey);
  const images=_newsletterFeedbackImages_();
  // Validate the editorial model before creating any delivery attempts.
  if((insight.signals||[]).some(item=>!item.reason_color))throw new Error('Regenera la publicación desde EDC NPS Lens e importa el ZIP actualizado: faltan los colores NPS de la newsletter.');
  // Persist the attempt before sending. Log only operational metadata, not report/customer content.
  const auditId=Utilities.getUuid(),startedAt=new Date();
  const auditSheet=_sheet_(NPS_LENS.newsletterAuditSheet);
  const deliverySheet=_sheet_(NPS_LENS.newsletterDeliverySheet);
  const deliveries=recipients.map(item=>({id:Utilities.getUuid(),email:item.email,subscriptionId:item.id||''}));
  _newsletterLocked_(()=>{
    auditSheet.appendRow([auditId,startedAt,viewer.email,mode,publication.scopeKey,publication.ownerSupportCompany,recipients.length,0,'SENDING','',showEvolutionNps?'full':'compact']);
    const start=deliverySheet.getLastRow()+1;
    deliverySheet.getRange(start,1,deliveries.length,NEWSLETTER_DELIVERY_HEADERS.length).setValues(deliveries.map(item=>[item.id,auditId,item.subscriptionId,item.email,publication.audienceKey,publication.ownerSupportCompany,publication.scopeKey,publication.year+'-'+String(publication.month).padStart(2,'0'),subject,'es',mode,showEvolutionNps?'full':'compact',startedAt,'PENDING']));
    deliveries.forEach((item,index)=>item.row=start+index);
    SpreadsheetApp.flush();
  });
  const messageIds=[];
  try {
    deliveries.forEach(item=>{
      const html=_newsletterHtml_(insight,reportUrl,publication.scopeKey,showEvolutionNps,publication.ownerSupportCompany,item,images);
      const plain=_newsletterPlain_(insight,reportUrl,publication.scopeKey,showEvolutionNps,publication.ownerSupportCompany,item);
      const raw=_newsletterMimeMessage_(item.email,subject,html,plain,sender,images);
      deliverySheet.getRange(item.row,14).setValue('SENDING');SpreadsheetApp.flush();
      const accepted=Gmail.Users.Messages.send({raw},'me');
      if(!accepted||!accepted.id)throw new Error('Gmail no ha confirmado el envío.');
      messageIds.push(String(accepted.id));
      deliverySheet.getRange(item.row,13,1,2).setValues([[new Date(),'SENT']]);SpreadsheetApp.flush();
    });
  }catch(error){
    _finishNewsletterAudit_(auditId,messageIds.length,messageIds.length?'PARTIAL':'ERROR','send_failed');
    throw new Error('Gmail ha aceptado '+messageIds.length+' de '+recipients.length+' mensajes. Revisa el histórico antes de repetir el envío.');
  }
  try { _finishNewsletterAudit_(auditId,messageIds.length,'SENT',''); } catch(error) {
    throw new Error('Gmail ha aceptado todos los mensajes, pero no se ha podido cerrar el registro de auditoría. No repitas el envío sin verificarlo.');
  }
  return {sent: recipients.length, at: new Date().toISOString(), presentationUrl: reportUrl,
    sender: sender.effective, senderName: NPS_LENS.newsletterSenderName, messageIds};
}

function testNewsletter(scopeKey, adminContext) {
  const viewer=_viewer_();_assertAdminContext_(viewer,adminContext);
  const publication=scopeKey?_publicationByKey_(scopeKey):null;
  if(!publication)throw new Error('Selecciona primero un ámbito.');
  return _sendNewsletterTo_([{email:viewer.email}],_newsletterSubject_(publication)+' [PRUEBA]',publication,'test',viewer);
}
function sendNewsletter(scopeKey, adminContext) {
  const viewer=_viewer_();_assertAdminContext_(viewer,adminContext);
  const publication=scopeKey?_publicationByKey_(scopeKey):null;
  if(!publication)throw new Error('Selecciona primero un ámbito.');
  const active=_newsletterRecipients_(publication.audienceKey).filter(item => item.active);
  if(!active.length)throw new Error('Activa al menos un destinatario.');
  const visible=_evolutionNpsVisible_();
  if(!_newsletterScopeAudit_(publication.scopeKey,viewer.email,visible).testVerified)throw new Error('Envía y revisa primero una prueba de esta edición con tu cuenta administradora.');
  return _sendNewsletterTo_(active,_newsletterSubject_(publication),publication,'send',viewer,visible);
}

const NEWSLETTER_AUDIT_HEADERS=Object.freeze(['newsletter_id','created_at','created_by','mode','scope_key','owner_support_company','requested','accepted','status','details','report_variant']);
function _finishNewsletterAudit_(id, accepted, status, details) {
  const lock=LockService.getScriptLock();lock.waitLock(5000);
  try{
    const sheet=_sheet_(NPS_LENS.newsletterAuditSheet),last=sheet.getLastRow();
    const found=sheet.getRange(2,1,last-1,1).createTextFinder(id).matchEntireCell(true).findNext();
    if(!found)throw new Error('No se encuentra el registro de auditoría del envío.');
    sheet.getRange(found.getRow(),8,1,3).setValues([[accepted,status,details]]);
  }finally{lock.releaseLock();}
}
function _readNewsletterAudit_() {
  const sheet=_spreadsheet_().getSheetByName(NPS_LENS.newsletterAuditSheet);
  if(!sheet)return {ready:false,rows:[],totalAccepted:0};
  const last=sheet.getLastRow();
  if(last<2)return {ready:true,rows:[],totalAccepted:0};
  const values=sheet.getRange(2,1,last-1,NEWSLETTER_AUDIT_HEADERS.length).getValues();
  return {ready:true,totalAccepted:values.filter(row=>row[3]==='send').reduce((n,row)=>n+(Number(row[7])||0),0),rows:values.slice(-100).reverse().map(row=>({id:String(row[0]),at:Number.isFinite(new Date(row[1]).getTime())?new Date(row[1]).toISOString():'',user:String(row[2]),mode:String(row[3]),scopeKey:String(row[4]),owner:String(row[5]),requested:Number(row[6])||0,accepted:Number(row[7])||0,status:String(row[8])}))};
}
function getNewsletterAudit(adminContext) {
  const viewer=_viewer_();_assertAdminContext_(viewer,adminContext);return _readNewsletterAudit_();
}

function _newsletterScopeAudit_(scopeKey, email, visible) {
  const sheet=_sheet_(NPS_LENS.newsletterAuditSheet),last=sheet.getLastRow();
  const result={testVerified:false,lastAttempt:null};
  if(last<2)return result;
  const variant=visible?'full':'compact';
  const values=sheet.getRange(2,1,last-1,NEWSLETTER_AUDIT_HEADERS.length).getValues();
  for(let i=values.length-1;i>=0;i--){
    const row=values[i];if(row[4]!==scopeKey)continue;
    if(!result.lastAttempt)result.lastAttempt={at:_newsletterDate_(row[1]),mode:String(row[3]),status:String(row[8]),requested:Number(row[6])||0,accepted:Number(row[7])||0};
    if(String(row[2])===email&&row[3]==='test'&&row[8]==='SENT'&&Number(row[7])===1&&row[10]===variant)result.testVerified=true;
    if(result.lastAttempt&&result.testVerified)break;
  }
  return result;
}
