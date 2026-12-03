function doGet(event) {
  const viewer = _viewer_();
  _assertViewer_(viewer);
  const requestedScope = String(event && event.parameter && event.parameter.scope || '').trim();
  viewer.causalMethodLocked = String(event && event.parameter && event.parameter.source || '') === 'newsletter';
  const publication = _entryPublication_(requestedScope, viewer.causalMethodLocked);
  viewer.scopeKey = publication ? publication.scopeKey : '';
  viewer.surveyType=publication?.surveyType||'unassigned';
  viewer.taxonomyChannel=publication?.taxonomyChannel||'Todos';
  viewer.evolutionNpsVisible = _evolutionNpsVisible_();
  viewer.reportUrl = publication ? _reportUrl_(publication.scopeKey,viewer.evolutionNpsVisible) : '';
  viewer.shellDeferred = Boolean(publication);
  viewer.publicationCatalog = viewer.causalMethodLocked ? [] : _publicationCatalog_(true);
  if (viewer.causalMethodLocked) { viewer.isAdmin=false; viewer.role='viewer'; delete viewer.adminSource; delete viewer.configurationReady; }
  if (viewer.isAdmin) {
    viewer.adminContext = _issueAdminContext_(viewer);
    viewer.newsletterCatalog = _publicationCatalog_(false);
    viewer.selectedScopeKey = (_selectedPublication_() || {}).scopeKey || '';
    viewer.administration = {version:NPS_LENS.version,generatedAt:publication ? publication.generatedAt : '',access:{
      email:viewer.email,role:viewer.role,source:viewer.adminSource,configurationReady:viewer.configurationReady}};
  }
  const template = HtmlService.createTemplateFromFile('Index');
  const bootstrap = {schema_version:'5.1',generated_at:publication ? publication.generatedAt : '',scope:{key:publication ? publication.scopeKey : ''},screens:{},static_views:{},filters:{}};
  template.publicationJson = JSON.stringify(bootstrap).replace(/</g,'\\u003c');
  template.viewerJson = JSON.stringify(viewer).replace(/</g,'\\u003c');
  template.adminBodyClass = viewer.isAdmin ? 'is-admin' : '';
  template.accessRole = viewer.role;
  template.appVersion = NPS_LENS.version;
  return template.evaluate()
    .setTitle('EDC NPS Lens · BBVA Banca de Empresas e Instituciones')
    .setFaviconUrl('https://raw.githubusercontent.com/felixdelbarrio/Market-Pulse/3a4ebca6387785f387441aabd591b3e1ba429e49/assets/favicon.png')
    .setXFrameOptionsMode(HtmlService.XFrameOptionsMode.ALLOWALL)
    .addMetaTag('viewport', 'width=device-width, initial-scale=1, viewport-fit=cover');
}

function getPublishedShell(scopeKey, compressed) {
  const viewer = _viewer_(); _assertViewer_(viewer);
  const publication = _publicationByKey_(scopeKey);
  if (!publication) throw new Error('El ámbito solicitado no está publicado.');
  const fileId = _property_(_publicationShellProperty_(publication.scopeKey));
  if (!fileId) throw new Error('Esta edición debe volver a publicarse para aplicar la carga optimizada.');
  const visible = _evolutionNpsVisible_();
  let payload;
  if (publication.snapshotFileId === fileId) {
    payload=compressed?_encodedSnapshot_(fileId):_webShellProjection_(_loadSnapshot_(fileId));
  } else {
    const projectionKey='web-projection-'+fileId;
    if(compressed) {
      payload=_readCachedSnapshot_(projectionKey);
      if(!payload) {
        const projected=_webShellProjection_(_loadSnapshot_(fileId));
        payload=Utilities.base64EncodeWebSafe(Utilities.gzip(Utilities.newBlob(JSON.stringify(projected),'application/json')).getBytes());
        _cacheEncodedSnapshot_(projectionKey,payload);
      }
    } else payload=_webShellProjection_(_loadSnapshot_(fileId));
  }
  return {encoding:compressed ? 'gzip-base64' : 'json',payload,
    evolutionNpsVisible:visible,reportUrl:_reportUrl_(publication.scopeKey,visible)};
}
