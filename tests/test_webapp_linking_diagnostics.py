"""Execute the static renderer against both current and legacy publications."""

import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_linking_diagnostics_render_empty_results_and_escape_scope() -> None:
    source = (ROOT / "webapp/apps-script/App.html").read_text()
    shared = (ROOT / "webapp/apps-script/FilterControls.html").read_text()
    shared = shared.removeprefix("<script>\n").removesuffix("</script>\n")
    helpers = source.split("  const rows =", 1)[1].split("  const summaryViews", 1)[0]
    population_helpers = source.split("  const ownerOf =", 1)[1].split(
        "  function renderGeographies", 1
    )[0]
    functions = []
    for name in [
        "tableFrame",
        "table",
        "evidenceText",
        "linkingDiagnostics",
        "linkingView",
        "renderScreenFilters",
    ]:
        function = "  function " + source.split("  function " + name + "(", 1)[1]
        function = function.replace("  function ", "  function " + name + "(", 1)
        functions.append(function.split("\n  function ", 1)[0])
    subprocess.run(
        [
            "node",
            "-e",
            "const window = {};\n"
            + shared
            + "\nconst rows ="
            + helpers
            + "\nconst ownerOf ="
            + population_helpers
            + "\n".join(functions)
            + r"""
const assert = require('node:assert/strict');
assert.equal(linkingDiagnostics(undefined), '');
assert.equal(linkingDiagnostics({}), '');
const diagnostics = {nps_total:100, nps_focus:20, nps_matchable:15,
  nps_non_matchable:5, linked_incidents:0, nps_coverage_pct:0,
  scope_requested_n1_n2:['<img src=x onerror=alert(1)>'],
  exclusions:{non_matchable:5}, principal_exclusion_reason:'non_matchable'};
diagnostics.evaluation_state = 'NOT_EVALUATED';
diagnostics.evaluation_message = 'Vínculos no evaluados: clasificación pendiente';
const html = linkingDiagnostics(diagnostics);
assert.ok(html.includes(diagnostics.evaluation_message));
assert.ok(linkingDiagnostics({...diagnostics, evaluation_state:'EVALUATED_NO_MATCH', evaluation_message:'Candidatos evaluados sin vínculos aceptados'}).includes('Candidatos evaluados sin vínculos aceptados'));
assert.ok(html.includes('Respuestas no analizables'));
// The same table provides visible labels in mobile cards and real headers on desktop.
const dataRows = [...html.matchAll(/<tr\b[^>]*>([\s\S]*?)<\/tr>/g)].map(row =>
  [...row[1].matchAll(/<td\b[^>]*>([\s\S]*?)<\/td>/g)].map(cell =>
    cell[1].replace(/^<span\b[^>]*class="record-label"[^>]*>.*?<\/span>/, '')));
assert.ok(dataRows.some(row => row[0] === 'Respuestas no analizables' && row[1] === '5'));
assert.ok(dataRows.some(row => row[0] === 'Incidencias enlazadas' && row[1] === '0'));
assert.ok(dataRows.some(row => row[0] === 'Cobertura sobre NPS (%)' && row[1] === '0'));
assert.ok(dataRows.some(row => row[0] === 'Sin comentario ni taxonomía útil' && row[1] === '5'));
assert.ok(html.includes('&lt;img'));
assert.ok(!html.includes('<img'));
assert.ok(html.includes('Sin comentario ni taxonomía útil'));
const linkingViews = [];
const contentTabs = () => '';
const hero = (title, copy, options) => title + copy + (options.body || '');
// The method now lives in the shared screen filter context, not in the hero.
const publication = {scope:{key:'edition',owner_support_company:'BBVA Argentina',survey_type:'canal',taxonomy_channel:'Web',causal_method_label:'Recorridos rotos'},filters:{year:'2026',month:'03',causal_channel:'App'}};
const viewer={causalMethodLocked:true};const scopeCatalog=[];const filterOptions=values=>values.map(value=>({value,label:value}));
const monthLabels = {'03':'Marzo'};
const state = {area:'insights',section:'linking',view:'situation',evidenceTopic:''};
const filterRoot = {};
const $ = () => filterRoot;
const fixedField = (key,label,value) => ({key,label,fixed:true,always:true,options:[{value,label:value}]});
let disposeScreenFilters = () => {};
const initialCommentFilters = null;
const geographyLoading = false;
let filterConfig;
window.NpsUI.mountFilters = (root,config) => {
  assert.equal(root,filterRoot);
  filterConfig=config;
  return () => {};
};
function assertLinkingScope(){
  renderScreenFilters();
  assert.equal(filterRoot.hidden,false);
  assert.equal(filterConfig.values.channel,'App');
  assert.equal(filterConfig.values.survey,'canal');
  assert.equal(filterConfig.values.taxonomy,'Web');
  assert.equal(filterConfig.values.method,'Recorridos rotos');
  assert.deepEqual(filterConfig.fields.map(field=>[field.key,field.fixed]),
    [['survey',true],['taxonomy',true],['year',true],['month',true],['channel',true],['method',true]]);
}
let linking = {available:false, diagnostics};
const empty = linkingView('situation');
assert.ok(empty.includes('Diagnóstico del cruce'));
assert.ok(empty.includes('Cruce todavía no disponible'));
assertLinkingScope();
const heading = () => '';
const metrics = () => '';
const topicFilter = () => '';
linking = {available:true, diagnostics};
assert.ok(linkingView('situation').includes('Diagnóstico del cruce'));
assertLinkingScope();
linking = {available:true};
assert.ok(!linkingView('situation').includes('Diagnóstico del cruce'));
linking = {available:false};
assert.ok(!linkingView('situation').includes('Diagnóstico del cruce'));
// Thermal filters include only available supported channels, never retired Other.
viewer.causalMethodLocked=false;
publication.scope={key:'mx-all',owner_support_company:'BBVA México',survey_type:'termico',taxonomy_channel:'Todos'};
scopeCatalog.push(...['Todos','Web','App','BBVA','Otros Canales'].map(channel=>({
  scopeKey:'mx-'+channel,ownerSupportCompany:'BBVA México',surveyType:'termico',taxonomyChannel:channel
})));
const comments={controls:{channels:['Todos','Web','App','BBVA','Otros Canales'],groups:['Todos']}};
state.section='nps-analysis';state.view='topics';state.scoreChannel='Todos';state.npsGroup='Todos';
renderScreenFilters();
const channelOptions=key=>filterConfig.fields.find(field=>field.key===key).options.map(option=>option.value);
assert.deepEqual(channelOptions('taxonomy'),['Todos','Web','App','BBVA']);
assert.deepEqual(channelOptions('channel'),['Todos','Web','App','BBVA']);
publication.scope={...publication.scope,key:'mx-legacy',taxonomy_channel:'Otros Canales',analysis_channel:'Otros Canales'};
state.scoreChannel='Otros Canales';renderScreenFilters();
assert.equal(filterConfig.fields.find(field=>field.key==='taxonomy').fixed,true);
assert.equal(filterConfig.values.taxonomy,'Otros Canales');
""",
        ],
        check=True,
        capture_output=True,
        text=True,
    )
