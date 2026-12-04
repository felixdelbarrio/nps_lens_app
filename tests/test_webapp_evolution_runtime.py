"""Verify persisted visibility through the actual newsletter MIME and Slides selection."""

import subprocess
from pathlib import Path


def test_saved_visibility_controls_newsletter_content_and_presentation():
    root = Path("webapp/apps-script")
    source = "\n".join(
        (root / name).read_text()
        for name in (
            "00_Brand.gs",
            "10_Publication.gs",
            "30_Administration.gs",
            "40_Newsletter.gs",
            "41_NewsletterEngagement.gs",
        )
    )
    script = (
        r"""
const assert = require('node:assert/strict');
const fs = require('node:fs');
const NPS_LENS = {
  version:'test',evolutionNpsVisibleProperty:'visible',selectedScopeProperty:'selected',
  newsletterSenderName:'NPS Lens',newsletterAuditSheet:'audit',newsletterDeliverySheet:'delivery',
  recipientsSheet:'recipients',maxActivityRows:50000
};
const properties = new Map([['selected','edition']]);
function _property_(key){return properties.get(key)||'';}
function _viewer_(){return {email:'admin@bbva.com',isAdmin:true};}
function _assertAdmin_(viewer){assert.equal(viewer.isAdmin,true);}
function _assertAdminContext_(viewer,token){_assertAdmin_(viewer);assert.equal(token,'grant');}
const audit=[], deliveries=[], recipients=[];
const LockService={getScriptLock:()=>({waitLock(){},releaseLock(){}})};
const SpreadsheetApp={flush(){}};
function _sheet_(name){
  const data={audit,delivery:deliveries,recipients}[name];
  assert.ok(data, 'Unknown sheet: '+name);
  return {
    appendRow:row=>data.push(row.slice()),
    getLastRow:()=>data.length+1,
    getRange:(row,col,n=1,width=1)=>({
      getValues:()=>Array.from({length:n},(_,i)=>Array.from({length:width},
        (_,j)=>data[row-2+i]?.[col-1+j]??'')),
      createTextFinder:id=>({matchEntireCell:()=>({findNext:()=>{
        const i=data.findIndex(item=>item[col-1]===id);return i<0?null:{getRow:()=>i+2};
      }})}),
      setValues:values=>{values.forEach((value,i)=>{
        const target=data[row-2+i]|| (data[row-2+i]=[]);
        value.forEach((cell,j)=>{target[col-1+j]=cell;});
      });},
      setValue:value=>{data[row-2][col-1]=value;}
    })
  };
}
const PropertiesService = {getScriptProperties:()=>({setProperty:(key,value)=>properties.set(key,value)})};
const ScriptApp = {getService:()=>({getUrl:()=> 'https://script.google.com/test/exec'})};
const Utilities = {
  Charset:{UTF_8:'utf8'}, getUuid:()=> 'test-message-'+Math.random(),
  base64Encode:value=>Buffer.from(value).toString('base64'),
  base64EncodeWebSafe:value=>Buffer.from(value).toString('base64url')
};
let delivered;
const sentMessages=[];
const Gmail = {Users:{Messages:{send:message=>{
  const mime=Buffer.from(message.raw,'base64url').toString();
  const subject=Buffer.from(mime.match(/Subject: =\?UTF-8\?B\?([^?]+)\?=/)[1],'base64').toString();
  assert.ok(subject.startsWith('[bIA]'));
  sentMessages.push({subject,to:mime.match(/\r\nTo: ([^\r\n]+)/)[1]});
  assert.ok(mime.includes('Content-ID: <bia-logo>'));
  assert.ok(mime.includes('Content-Type: multipart/related;'));
  delivered=[...mime.matchAll(/Content-Transfer-Encoding: base64\r\n\r\n([\s\S]*?)\r\n--/g)]
    .map(match=>Buffer.from(match[1],'base64'));
  assert.equal(delivered.length,5);
  assert.ok(!mime.includes("Content-ID: <bbva-logo>"));
  assert.ok(delivered[2].subarray(0,8).equals(Buffer.from([137,80,78,71,13,10,26,10])));
  assert.equal(delivered[2].toString('base64'), BRAND.initiative_logo);
  for (const [index, cid, file, rating] of [
    [3,'feedback-positive','thumbs-up-right.png','positive'],
    [4,'feedback-negative','thumbs-down-right.png','negative']
  ]) {
    assert.ok(mime.includes('Content-ID: <'+cid+'>'));
    assert.ok(mime.includes('Content-Disposition: inline; filename="'+cid+'.png"'));
    assert.deepEqual(delivered[index],fs.readFileSync('frontend/public/assets/brand/'+file));
    assert.ok(delivered[1].toString().includes('src="cid:'+cid+'" width="32" height="32"'));
    assert.ok(delivered[1].toString().includes('feedback='+rating));
  }
  assert.ok(!delivered[1].toString().includes('>Útil</a>'));
  assert.ok(!delivered[1].toString().includes('>Mejorable</a>'));
  delivered=delivered.slice(0,2).map(value=>value.toString());
  assert.ok(delivered[1].includes('src="cid:bia-logo"'));
  assert.ok(delivered[1].includes(BRAND.email_corporate_heading));
  assert.ok(delivered[1].includes("México · NPS Térmico · Todos · Agosto"));
  assert.ok(delivered[1].includes(BRAND.email_hero_style));
  assert.ok(delivered[1].includes(BRAND.email_light_meta));
  assert.ok(delivered[1].includes(BRAND.email_dark_css));
  assert.ok(delivered[1].includes(BRAND.email_hero_text_open));
  assert.ok(delivered[1].includes('class="nps-newsletter"'));
  assert.ok(delivered[1].includes('color:#c30a0a;-webkit-text-fill-color:#c30a0a'));
  assert.ok(delivered[1].includes('color:#42a64c;-webkit-text-fill-color:#42a64c'));
  assert.ok(!delivered[1].includes("Lectura de 30 segundos"));
  return {id:'accepted'};
}}}};
"""
        + source
        + r"""
_newsletterSenderIdentity_=()=>({ready:true,effective:'sender@bbva.com'});
recipients.push(...['first','second','inactive'].map((name,i)=>['mx','México',name+'@bbva.com',i<2,'','','','','es','sub-'+i]));
const insight={brand:'BBVA',product:'NPS Lens',promise:'Escucha del cliente',period:'Agosto',
  headline:'Titular con NPS',lead:'Balance de NPS del periodo',
  scorecard:[{label:'NPS mensual',value:'17,42',delta:'-0,68'}],
  quotes:['La página es lenta'],signals:[
    {label:'Continuidad',reason:'Incidencias recurrentes',reason_color:'#c30a0a'},
    {label:'Tema cliente',reason:'NPS -94,67; 94,67% detractores; 150 opiniones.',reason_color:'#c30a0a'},
    {label:'Atención',reason:'NPS 29,17',reason_color:'#42a64c'}
  ]};
publicationRowsCache=[{scopeKey:'edition',audienceKey:'mx',slidesFileId:'full',ownerSupportCompany:'México',
  year:'2026',month:'10',causalMethodLabel:'LLM',newsletterInsight:JSON.stringify(insight),
  ..._surveyMetadata_('México',insight)}];
properties.set(_compactSlidesProperty_('edition'),'compact');
const original=JSON.stringify(insight);
assert.equal(getNewsletterWorkspace('edition','grant').testVerified,false);
assert.throws(()=>sendNewsletter('edition','grant'),/primero una prueba/);
for(const visible of [false,true,false]){
  const saved=saveEvolutionNpsSettings(visible,'edition','grant');
  assert.equal(getEvolutionNpsSettings('grant').visible,visible);
  const report=visible?'full':'compact';
  assert.equal(saved.reportUrl,'https://docs.google.com/presentation/d/'+report+'/edit');
  if(visible){
    assert.equal(getNewsletterWorkspace('edition','grant').testVerified,false);
    assert.throws(()=>sendNewsletter('edition','grant'),/primero una prueba/);
  }
  const sent=testNewsletter('edition','grant');
  assert.ok(sentMessages.at(-1).subject.endsWith(' [PRUEBA]'));
  assert.equal(sentMessages.at(-1).to,'admin@bbva.com');
  assert.equal(sent.presentationUrl,saved.reportUrl);
  const workspace=getNewsletterWorkspace('edition','grant');
  assert.ok(workspace.subject.startsWith('[bIA]'));
  assert.ok(!workspace.subject.includes('[PRUEBA]'));
  assert.equal(workspace.testVerified,true);
  const broadcast=sendNewsletter('edition','grant');
  assert.equal(broadcast.sent,2);
  assert.equal(broadcast.presentationUrl,saved.reportUrl);
  assert.deepEqual(sentMessages.slice(-2).map(message=>message.to),['first@bbva.com','second@bbva.com']);
  assert.ok(sentMessages.slice(-2).every(message=>message.subject===workspace.subject));
  assert.equal(delivered.length,2);
  for(const content of delivered){
    assert.equal(content.includes(insight.headline),visible);
    assert.equal(content.includes(insight.lead),visible);
    assert.equal(content.includes('NPS mensual'),visible);
    assert.equal(content.includes('17,42'),visible);
    for(const signal of insight.signals){
      assert.ok(content.includes(signal.label));
      assert.ok(content.includes(signal.reason));
    }
    assert.ok(content.includes('bIA'));
    assert.ok(content.includes('Banca Inteligente y Autónoma'));
    assert.ok(content.includes('La página es lenta'));
    assert.ok(content.includes('Incidencias recurrentes'));
    assert.ok(content.includes(saved.reportUrl));
    assert.ok(content.includes('?source=newsletter&scope=edition'));
  }
  assert.equal(delivered[0].includes('INDICADORES'),visible);
  assert.equal(delivered[1].includes('<table class="metric-table"'),visible);
}
_viewer_=()=>({email:'other-admin@bbva.com',isAdmin:true});
assert.equal(getNewsletterWorkspace('edition','grant').testVerified,false);
assert.throws(()=>sendNewsletter('edition','grant'),/primero una prueba/);
assert.equal(JSON.stringify(insight),original);
assert.throws(()=>_newsletterHtml_({...insight,signals:[{label:"Tema",reason:"NPS -90"}]},"report","edition",true,"México"),/Regenera la publicación/);
"""
    )
    result = subprocess.run(["node"], input=script, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
