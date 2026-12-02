function onOpen() {
  SpreadsheetApp.getUi().createMenu('EDC NPS Lens')
    .addItem('Validar configuración', 'getAdministration_')
    .addItem('Diagnosticar acceso', 'diagnoseNpsLensAccess_')
    .addItem('Preparar administración', 'setupFromActiveSpreadsheet_')
    .addItem('Borrar cachés e informes', 'clearNpsLensCachesAndReports_')
    .addToUi();
}

function setupFromActiveSpreadsheet_() {
  const active = SpreadsheetApp.getActiveSpreadsheet();
  return setupNpsLensWebApp_(active ? active.getId() : '', '');
}

function clearNpsLensCachesAndReports_() {
  const viewer = _viewer_(); _assertAdmin_(viewer);
  const lock = LockService.getScriptLock(); lock.waitLock(30000);
  try {
    const rows = _publicationRows_(), properties = PropertiesService.getScriptProperties(), stored = properties.getProperties();
    const ids = Array.from(new Set(rows.flatMap(item => [item.snapshotFileId,item.pptxFileId,item.slidesFileId,
      stored[_publicationShellProperty_(item.scopeKey)],stored[_compactPptxProperty_(item.scopeKey)],
      stored[_compactSlidesProperty_(item.scopeKey)]]).filter(Boolean)));
    const failed = [];
    ids.forEach(id => { try { DriveApp.getFileById(id).setTrashed(true); } catch (error) { failed.push(id); } });
    if (failed.length) throw new Error('No se han podido enviar a la papelera ' + failed.length + ' ficheros.');
    const sheet = _sheet_(NPS_LENS.publicationsSheet), lastRow = sheet.getLastRow();
    if (lastRow > 1) sheet.getRange(2,1,lastRow-1,PUBLICATION_HEADERS.length).clearContent();
    rows.forEach(item => {
      properties.deleteProperty(_publicationShellProperty_(item.scopeKey));
      properties.deleteProperty(_compactPptxProperty_(item.scopeKey));
      properties.deleteProperty(_compactSlidesProperty_(item.scopeKey));
    });
    properties.deleteProperty(NPS_LENS.selectedScopeProperty);
    NPS_LENS_REQUEST.cacheEpoch = String(Date.now());
    properties.setProperty(NPS_LENS.cacheEpochProperty, NPS_LENS_REQUEST.cacheEpoch);
    publicationRowsCache = [];
    return {ok:true,filesTrashed:ids.length,publicationsDeleted:rows.length};
  } finally { lock.releaseLock(); }
}
