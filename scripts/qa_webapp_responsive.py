"""Synthetic Chromium smoke checks; run after regenerating BrandIdentity. Requires Playwright."""
import json,re,os,shutil
from pathlib import Path
from playwright.sync_api import sync_playwright
R=Path(__file__).resolve().parents[1]; W=R/'webapp/apps-script'
fixture={'generated_at':'2026-11-30T12:00:00Z','filters':{'service_origin':'BBVA España','year':'2026','month':'11'},'scope':{'key':'qa','causal_method_label':'Journeys'},'screens':{'dashboard':{'context_label':'Noviembre 2026','kpis':{'comments':20,'classic_nps':35},'overview':{}},'comments':{'controls':{'channels':['Todos','Web','App'],'groups':['Todos','Detractores','Promotores'],'dimensions':['Palanca','Subpalanca'],'defaults':{'channel':'Web','group':'Detractores','dimension':'Palanca'}},'topics':{'Web':{'Detractores':{'scope':{'title':'Problemas de acceso','count_label':'Opiniones'},'rows':[{'n':3,'top_terms':['Acceso'],'examples':['Ejemplo sintético']}],'insights':['Racional de prueba']}}}},'linking':{'available':True,'situation':{'evidence':{'rows':[{'NPS Topic':'Acceso','Comentario':'Ejemplo sintético'}]}},'scenarios':{'cards':[{'title':'Prueba de escenario','incident_records':[{'incident_id':'INC123','summary':'Prueba'}],'comment_records':[{'comment_id':'QA123','comment':'Prueba'}]}]}},'data':{'nps':{'rows':[{'ID':'QA','Comentario':'Texto de prueba'}]},'helix':{'rows':[]}}}}
index=(W/'Index.html').read_text(); includes=lambda s:re.sub(r"<\?!=\s*include\('([^']+)'\)\s*\?>",lambda m:(W/(m[1]+'.html')).read_text(),s)
index=includes(index);index=re.sub(r'<script src="https://cdn.plot.ly/[^>]+></script>','',index);index=re.sub(r'<\?= BRAND\.([^ ]+) \?>',lambda m:{'initiative':'bIA','initiative_name':'Banca Inteligente y Autónoma','initiative_credit':'Impulsado por'}.get(m[1],''),index);index=index.replace('<?!= publicationJson ?>',json.dumps(fixture));
def result(path):
 admin=path.endswith('/admin'); hidden=path.endswith('/hidden')
 viewer={'isAdmin':admin,'local':True,'evolutionNpsVisible':not hidden,'scopeKey':'qa','reportUrl':'','publicationCatalog':[]}
 return index.replace('<?!= viewerJson ?>',json.dumps(viewer)).replace('<?= adminBodyClass ?>','is-admin' if admin else '').replace('<?= accessRole ?>','admin' if admin else 'viewer').replace('<?= appVersion ?>','qa')
def load(page,path):
 page.goto('about:blank'); url,_,hash_=path.partition('#')
 if hash_: page.evaluate('(hash)=>location.hash=hash',hash_)
 page.set_content(result(url),wait_until='domcontentloaded')
base='https://example.test' 
with sync_playwright() as p:
 b=p.chromium.launch(executable_path=os.environ.get("CHROMIUM_PATH") or shutil.which("chromium"),args=['--no-sandbox']);page=b.new_page();errors=[];page.on('pageerror',lambda e:errors.append(str(e)));page.set_default_timeout(2200);page.route('**/*',lambda route:route.fulfill(content_type='text/html; charset=utf-8',body=result(route.request.url.split('#')[0])))
 for width in [1440,1024,768,390,320]:
  page.set_viewport_size({'width':width,'height':900});load(page,'/reader');page.wait_for_selector('#primary-nav button',state='visible');assert page.locator('#admin-nav').count()==0
  for route in ['summary','nps-analysis','linking']:
   page.locator(f'#primary-nav [data-view="{route}"]').click();page.wait_for_timeout(50)
   assert page.locator('#content .error').count()==0,(route,page.locator('#content').inner_text()[:250]);assert page.evaluate('document.documentElement.scrollWidth <= innerWidth+1'),(width,route,page.evaluate('document.documentElement.scrollWidth'),page.evaluate('''[...document.querySelectorAll('body *')].filter(e=>e.scrollWidth>e.clientWidth+1&&getComputedStyle(e).overflowX==='visible').slice(0,30).map(e=>[e.tagName,e.className,e.clientWidth,e.scrollWidth,e.innerText?.slice(0,60)])'''))
  page.locator('#primary-nav [data-view="nps-analysis"]').click();panel=page.locator('#screen-filters');panel.get_by_role('button',name='Filtros',exact=True).click();page.get_by_role('button',name='Canal: Web',exact=True).click();page.get_by_role('option',name='App',exact=True).click();assert panel.locator('.filter-chips').inner_text().find('Canal: Web')>=0;page.get_by_role('button',name='Cerrar panel').click();assert panel.locator('.filter-chips').inner_text().find('Canal: Web')>=0
  panel.get_by_role('button',name='Filtros',exact=True).click();page.get_by_role('button',name='Canal: Web',exact=True).click();page.get_by_role('option',name='App',exact=True).click();page.get_by_role('button',name='Aplicar filtros').click();assert 'Canal: App' in panel.locator('.filter-chips').inner_text();assert page.locator('#content .error').count()==0
  panel.get_by_role('button',name='Quitar filtro Canal').click();assert 'Canal: Todos' in panel.locator('.filter-chips').inner_text();assert page.evaluate('document.documentElement.scrollWidth <= innerWidth+1')
  print('PASS reader '+str(width)+'px: three routes, draft/cancel/apply/remove, no horizontal overflow',flush=True)
 for width in [1440,390,320]:
  page.set_viewport_size({'width':width,'height':900});load(page,'/admin');page.locator('#admin-nav').click();page.wait_for_timeout(100)
  for route in ['import','data','newsletter','settings']:
   page.locator(f'#secondary-nav [data-admin-route="{route}"]').click();page.wait_for_timeout(200);assert page.evaluate('document.documentElement.scrollWidth <= innerWidth+1'),(width,route,page.evaluate('document.documentElement.scrollWidth'),page.evaluate('''[...document.querySelectorAll('body *')].filter(e=>e.scrollWidth>e.clientWidth+1&&getComputedStyle(e).overflowX==='visible').slice(0,30).map(e=>[e.tagName,e.className,e.clientWidth,e.scrollWidth,e.innerText?.slice(0,60)])'''));assert not page.locator('#content').inner_text().startswith('No se ha podido abrir la edición')
  print('PASS admin '+str(width)+'px: four admin routes and viewport overflow',flush=True)
 load(page,'/hidden#insights/summary/period-aggregates');page.wait_for_selector('#primary-nav button',state='visible');assert page.locator('[data-view="summary"]').count()==0;assert page.locator('#screen-title').inner_text()=='Comentarios';load(page,'/reader#admin/settings/evolution');page.wait_for_selector('#primary-nav button',state='visible');assert page.locator('#admin-nav').count()==0;assert page.locator('#secondary-nav').is_hidden();assert not errors,errors;print('PASS hidden evolution and reader direct admin hash; no JS exceptions',flush=True)
 b.close()
