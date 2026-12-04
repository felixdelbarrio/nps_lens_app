function _administration_(publication, viewer) {
  return {
    version: NPS_LENS.version,
    generatedAt: publication ? publication.generatedAt : '',
    selectedScopeKey: publication ? publication.scopeKey : '',
    reportUrl: publication ? _reportUrl_(publication.scopeKey,_evolutionNpsVisible_()) : '',
    access: {
      email: viewer.email,
      role: viewer.role,
      source: viewer.adminSource,
      configurationReady: viewer.configurationReady
    }
  };
}

function _evolutionNpsVisible_() {
  return _property_(NPS_LENS.evolutionNpsVisibleProperty).toLowerCase() !== 'false';
}

function getEvolutionNpsSettings(adminContext) {
  const viewer = _viewer_(); _assertAdminContext_(viewer, adminContext);
  return {visible:_evolutionNpsVisible_()};
}

function saveEvolutionNpsSettings(visible, scopeKey, adminContext) {
  const viewer = _viewer_(); _assertAdminContext_(viewer, adminContext);
  const savedVisible = visible !== false;
  const publication = String(scopeKey || '').trim() ? _publicationByKey_(scopeKey) : null;
  const reportUrl = publication ? _reportUrl_(publication.scopeKey,savedVisible) : '';
  PropertiesService.getScriptProperties().setProperty(NPS_LENS.evolutionNpsVisibleProperty, savedVisible ? 'true' : 'false');
  return {visible:savedVisible,reportUrl};
}

function getAdministration_() {
  const viewer = _viewer_(); _assertAdmin_(viewer);
  return _administration_(_selectedPublication_(), viewer);
}

function diagnoseNpsLensAccess_() {
  const viewer = _viewer_();
  _assertViewer_(viewer);
  return {
    version: NPS_LENS.version,
    email: viewer.email,
    role: viewer.role,
    adminSource: viewer.adminSource,
    configurationReady: viewer.configurationReady,
    webAppUrl: ScriptApp.getService().getUrl()
  };
}

function setupNpsLensWebApp_(spreadsheetId, adminEmails) {
  ScriptApp.requireAllScopes(ScriptApp.AuthMode.FULL);
  const viewer = _viewer_();
  const configuredAdmins = _property_(NPS_LENS.adminEmailsProperty);
  if (configuredAdmins) {
    _assertAdmin_(viewer);
  } else if (!viewer.domainAllowed || viewer.adminSource !== 'initial-admin') {
    throw new Error('La configuración inicial debe realizarla el administrador inicial.');
  }
  const adminSource = String(adminEmails || '').trim() || configuredAdmins || viewer.email;
  const admins = Array.from(new Set(adminSource.split(/[;,\s]+/)
    .map(value => value.trim().toLowerCase()).filter(Boolean)));
  const corporateEmail = new RegExp('^[^\\s@]+@' + NPS_LENS.domain.replace('.', '\\.') + '$');
  if (!admins.length || admins.some(email => !corporateEmail.test(email))) {
    throw new Error('Configura al menos un administrador del dominio BBVA.');
  }
  const configuredSpreadsheetId = _property_('NPS_LENS_SPREADSHEET_ID');
  const requestedSpreadsheetId = String(spreadsheetId || '').trim() || configuredSpreadsheetId;
  const created = !requestedSpreadsheetId;
  const book = created
    ? SpreadsheetApp.create('EDC NPS Lens · Administración')
    : SpreadsheetApp.openById(requestedSpreadsheetId);
  const cleanSpreadsheetId = book.getId();
  const specifications = [[NPS_LENS.activitySheet, ACTIVITY_HEADERS], [NPS_LENS.recipientsSheet, NEWSLETTER_RECIPIENT_HEADERS], [NPS_LENS.publicationsSheet, PUBLICATION_HEADERS], [NPS_LENS.newsletterAuditSheet, NEWSLETTER_AUDIT_HEADERS], [NPS_LENS.newsletterDeliverySheet, NEWSLETTER_DELIVERY_HEADERS], [NPS_LENS.newsletterFeedbackSheet, NEWSLETTER_FEEDBACK_HEADERS], [NPS_LENS.newsletterEventSheet, NEWSLETTER_EVENT_HEADERS]];
  specifications.forEach(specification => {
    let sheet = book.getSheetByName(specification[0]);
    if (!sheet) sheet = book.insertSheet(specification[0]);
    if (!sheet.getLastRow()) sheet.appendRow(specification[1]);
    else {
      const current = sheet.getRange(1, 1, 1, sheet.getLastColumn()).getValues()[0].map(String);
      const expected = specification[1];
      if (current.join('\u0000') !== expected.join('\u0000')) {
        if (specification[0]===NPS_LENS.recipientsSheet && current.join('\u0000')===expected.slice(0,8).join('\u0000')) {
          sheet.getRange(1,9,1,2).setValues([expected.slice(8)]);
        } else if (sheet.getLastRow() === 1) {
          sheet.clearContents(); sheet.getRange(1,1,1,expected.length).setValues([expected]);
        } else throw new Error('La hoja ' + specification[0] + ' tiene un contrato obsoleto con datos. Revísala antes de continuar.');
      }
    }
    sheet.setFrozenRows(1);
  });
  if (created) {
    const administrativeSheets = new Set(specifications.map(specification => specification[0]));
    book.getSheets().filter(sheet => !administrativeSheets.has(sheet.getName())).forEach(sheet => book.deleteSheet(sheet));
  }
  PropertiesService.getScriptProperties().setProperties({
    NPS_LENS_SPREADSHEET_ID: cleanSpreadsheetId,
    [NPS_LENS.adminEmailsProperty]: admins.join(',')
  });
  NPS_LENS_REQUEST.spreadsheet = book;
  NPS_LENS_REQUEST.sheets = {};
  NPS_LENS_REQUEST.viewer = null;
  const result = {
    ok: true,
    version: NPS_LENS.version,
    created,
    spreadsheetId: cleanSpreadsheetId,
    spreadsheetUrl: book.getUrl(),
    administrators: admins,
    sheets: specifications.map(specification => specification[0]),
    webAppUrl: ScriptApp.getService().getUrl()
  };
  console.log(JSON.stringify(result));
  return result;
}

function getAdminConsole(adminContext) {
  const viewer=_viewer_(); _assertAdminContext_(viewer,adminContext);
  const publications=_publicationRows_(), latest=_latestPublications_(), folder=_property_(NPS_LENS.publicationFolderProperty);
  const audit=_readNewsletterAudit_(), usage=_usageAnalytics_();
  return {version:NPS_LENS.version,generatedAt:new Date().toISOString(),contract:'5.1',
    newsletterAccepted:audit.totalAccepted,newsletterAuditReady:audit.ready,analyticsUsers:usage.adoptionUsers.length,analyticsEvents:usage.tracking.rowsAnalyzed,
    lastImportAt:publications.reduce((latest,item)=>Math.max(latest,new Date(item.importedAt||0).getTime()||0),0)||null,
    publications:publications.length,audiences:latest.length,
    reports:publications.filter(item=>item.slidesFileId).length,folderConfigured:Boolean(folder),
    latest:latest.map(item=>({owner:item.ownerSupportCompany,period:item.year+'-'+item.month,generatedAt:item.generatedAt,importedAt:String(item.importedAt||''),method:item.causalMethodLabel})),
    access:{email:viewer.email,ready:viewer.configurationReady}};
}
