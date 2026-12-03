const PUBLICATION_HEADERS = Object.freeze([
  'scope_key', 'audience_key', 'owner_support_company', 'year', 'month', 'causal_method',
  'causal_method_label', 'edition_file_id', 'pptx_file_id', 'slides_file_id',
  'newsletter_insight', 'generated_at', 'imported_at', 'imported_by'
]);
const DRIVE_FOLDER_MIME = 'application/vnd.google-apps.folder';
const SNAPSHOT_CACHE_SECONDS = 21600;
const SNAPSHOT_CACHE_CHUNK_CHARS = 80000;
let publicationRowsCache = null;

function _publicationShellProperty_(scopeKey) {
  return 'NPS_LENS_SHELL_' + String(scopeKey || '').trim();
}

function _compactPptxProperty_(scopeKey) {
  return 'NPS_LENS_COMPACT_PPTX_' + String(scopeKey || '').trim();
}

function _compactSlidesProperty_(scopeKey) {
  return 'NPS_LENS_COMPACT_SLIDES_' + String(scopeKey || '').trim();
}

function _clearPublicationCache_() {
  publicationRowsCache = null;
  CacheService.getScriptCache().remove(_cacheKey_('publications-survey-v1'));
}

// Keep the sheet contract unchanged: scope metadata travels in newsletter_insight.
function _surveyMetadata_(owner, raw) {
  let metadata={};
  try { metadata=typeof raw==='string'?JSON.parse(raw||'{}'):raw||{}; } catch (_) {}
  const country=String(owner||'').normalize('NFD').replace(/[\u0300-\u036f]/g,'').trim().toLowerCase().replace(/^bbva\s+/, '');
  const legacy=country==='argentina'?'canal':country==='mexico'?'termico':'unassigned';
  return {surveyType:['canal','termico'].includes(metadata.survey_type)?metadata.survey_type:legacy,
    taxonomyChannel:String(metadata.taxonomy_channel||'Todos')};
}
function _surveyLabel_(type) {return {canal:'Canal',termico:'Térmico',unassigned:'Sin asignar'}[type]||'Sin asignar';}
function _populationKey_(item) {return JSON.stringify([item.audienceKey,item.surveyType,item.taxonomyChannel.toLowerCase()]);}

// Retired channels remain available by immutable edition key and in admin history.
function _selectablePublication_(item) {
  const channel=String(item.taxonomyChannel||'Todos').toLowerCase();
  return ['todos','web','app'].includes(channel) || (channel==='bbva' && item.surveyType!=='canal');
}

function _publicationRows_() {
  if (publicationRowsCache) return publicationRowsCache;
  const cacheKey = _cacheKey_('publications-survey-v1');
  const cached = CacheService.getScriptCache().get(cacheKey);
  if (cached) {
    publicationRowsCache = JSON.parse(cached);
    return publicationRowsCache;
  }
  const sheet = _sheet_(NPS_LENS.publicationsSheet);
  if (sheet.getLastRow() <= 1) return [];
  publicationRowsCache = sheet.getRange(2, 1, sheet.getLastRow() - 1, PUBLICATION_HEADERS.length).getValues()
    .map((row, index) => ({row: index + 2, scopeKey: String(row[0]), audienceKey: String(row[1]),
      ownerSupportCompany: String(row[2]), year: String(row[3]), month: String(row[4]),
      causalMethod: String(row[5]), causalMethodLabel: String(row[6]), snapshotFileId: String(row[7]),
      pptxFileId: String(row[8]), slidesFileId: String(row[9]), newsletterInsight:String(row[10]||''),
      generatedAt:String(row[11]),importedAt:row[12],importedBy:String(row[13]),..._surveyMetadata_(row[2],row[10])}));
  const serialized = JSON.stringify(publicationRowsCache);
  if (serialized.length < 90000) CacheService.getScriptCache().put(cacheKey, serialized, 300);
  return publicationRowsCache;
}

function _publicationByKey_(scopeKey) {
  const key = String(scopeKey || '').trim();
  const rows = _publicationRows_();
  if (!rows.length) return null;
  if (key) return rows.find(item => item.scopeKey === key) || null;
  const latest=_latestPublications_().filter(_selectablePublication_);
  return latest.find(item=>item.surveyType==='canal'&&item.taxonomyChannel==='Todos') || latest.find(item=>item.surveyType==='canal') || latest[0] || null;
}

function _latestPublications_() {
  const latest = new Map();
  const ordered = _publicationRows_().slice().sort((a, b) =>
    new Date(b.generatedAt || 0).getTime() - new Date(a.generatedAt || 0).getTime() ||
    new Date(b.importedAt || 0).getTime() - new Date(a.importedAt || 0).getTime());
  ordered.forEach(item => {
    const key=_populationKey_(item);
    if (!latest.has(key)) latest.set(key,item);
  });
  return Array.from(latest.values());
}

function _entryPublication_(scopeKey, newsletter) {
  const requested = _publicationByKey_(scopeKey);
  if (scopeKey && !requested) throw new Error('El ámbito solicitado no está publicado.');
  if (newsletter) {
    if (!scopeKey) throw new Error('La newsletter no identifica su edición.');
    return requested;
  }
  return requested ? _latestPublications_().find(item => _populationKey_(item) === _populationKey_(requested)) : null;
}

function _selectedPublication_() { return _publicationByKey_(_property_(NPS_LENS.selectedScopeProperty)); }

function _validateEdition_(payload) {
  if (!payload || !['5.0','5.1'].includes(payload.schema_version) || !payload.manifest || !payload.screens || !payload.scope) {
    throw new Error('La edición no cumple el contrato EDC NPS Lens.');
  }
  ['dashboard','linking',...(payload.schema_version==='5.1'?['comments']:[])].forEach(name => {
    if (!payload.screens[name] || typeof payload.screens[name] !== 'object') throw new Error('Falta la pantalla requerida: '+name+'.');
  });
  ['key','audience_key','owner_support_company','year','month','causal_method','causal_method_label'].forEach(name => {
    if (!String(payload.scope[name] || '').trim()) throw new Error('Falta el dato de ámbito: '+name+'.');
  });
  if (Object.prototype.hasOwnProperty.call(payload.scope,'analysis_channel')) {
    const channel=String(payload.scope.analysis_channel||'');
    if (channel!==payload.scope.taxonomy_channel || channel!==payload.filters?.analysis_channel || channel!==payload.filters?.score_channel || channel!==payload.filters?.causal_channel) throw new Error('Canal de análisis incoherente en la edición.');
  }
  if (Object.prototype.hasOwnProperty.call(payload.scope,'survey_type')) {
    if (!['canal','termico'].includes(payload.scope.survey_type) || !String(payload.scope.taxonomy_channel||'').trim() ||
        payload.filters?.survey_type!==payload.scope.survey_type || payload.filters?.taxonomy_channel!==payload.scope.taxonomy_channel) {
      throw new Error('El tipo de NPS o la taxonomía no coinciden con el ámbito de la edición.');
    }
  }
  return payload;
}

function _validateArchive_(payload) {
  _validateEdition_(payload);
  if (payload.schema_version !== '5.1' || Object.prototype.hasOwnProperty.call(payload,'snapshots') ||
      Object.keys(payload.screens).some(name=>!['dashboard','comments','linking'].includes(name)) ||
      ['data_rows','truncated'].some(name=>Object.prototype.hasOwnProperty.call(payload.manifest,name))) {
    throw new Error('Regenera la edición con EDC NPS Lens: el contrato web 5.1 no admite datasets locales.');
  }
  return payload;
}

function _webShellProjection_(payload) {
  _validateEdition_(payload);
  const {snapshots, ...shell}=payload;
  shell.screens=Object.fromEntries(Object.entries(payload.screens).filter(([name])=>['dashboard','comments','linking'].includes(name)));
  shell.manifest={...payload.manifest};
  delete shell.manifest.data_rows; delete shell.manifest.truncated;
  return shell;
}

function _snapshotCacheKey_(fileId) {
  return _cacheKey_('snapshot-' + fileId);
}

function _cacheEncodedSnapshot_(fileId, encoded) {
  try {
    const chunks = [];
    for (let offset = 0; offset < encoded.length; offset += SNAPSHOT_CACHE_CHUNK_CHARS) {
      chunks.push(encoded.slice(offset, offset + SNAPSHOT_CACHE_CHUNK_CHARS));
    }
    const key = _snapshotCacheKey_(fileId), values = {};
    chunks.forEach((chunk, index) => { values[key + '-' + index] = chunk; });
    values[key] = String(chunks.length);
    CacheService.getScriptCache().putAll(values, SNAPSHOT_CACHE_SECONDS);
  } catch (error) {
    console.warn('No se pudo precalentar el snapshot ' + fileId + ': ' + error.message);
  }
}

function _readCachedSnapshot_(fileId) {
  const cache = CacheService.getScriptCache(), key = _snapshotCacheKey_(fileId);
  const count = Number(cache.get(key));
  try {
    if (count > 0) {
      const keys = Array.from({length:count}, (_, index) => key + '-' + index);
      const values = cache.getAll(keys);
      if (keys.every(chunkKey => values[chunkKey])) {
        return keys.map(chunkKey => values[chunkKey]).join('');
      }
    }
  } catch (error) { cache.remove(key); }
  return null;

}

function _encodedSnapshot_(fileId) {
  const cached=_readCachedSnapshot_(fileId); if(cached)return cached;
  const blob = DriveApp.getFileById(fileId).getBlob(), bytes = blob.getBytes();
  const gzipBytes = bytes[0] === 31 && (bytes[1] === 139 || bytes[1] === -117)
    ? bytes : Utilities.gzip(Utilities.newBlob(bytes, 'application/json', 'snapshot.json')).getBytes();
  const encoded = Utilities.base64EncodeWebSafe(gzipBytes);
  _cacheEncodedSnapshot_(fileId, encoded);
  return encoded;
}

function _loadSnapshot_(fileId) {
  const bytes = Utilities.base64DecodeWebSafe(_encodedSnapshot_(fileId));
  const gzipBlob = Utilities.newBlob(bytes, 'application/gzip', 'snapshot.json.gz');
  return JSON.parse(Utilities.ungzip(gzipBlob).getDataAsString('UTF-8'));
}

function _publishedShell_(scopeKey) {
  const publication = _publicationByKey_(scopeKey);
  if (!publication) return {schema_version:'5.1',generated_at:'',screens:{},scope:{},manifest:{status:'Sin edición publicada'}};
  const fileId = _property_(_publicationShellProperty_(publication.scopeKey));
  if (!fileId) throw new Error('Esta edición debe volver a publicarse para aplicar la carga optimizada.');
  return _webShellProjection_(_loadSnapshot_(fileId));
}

function _folderId_(reference) {
  const raw = String(reference || '').trim().replace(/^folder:/,'').replace(/^drive:/,'');
  const match = raw.match(/\/folders\/([A-Za-z0-9_-]+)/) || raw.match(/[?&]id=([A-Za-z0-9_-]+)/);
  const id = match ? match[1] : raw;
  if (!/^[A-Za-z0-9_-]{10,}$/.test(id)) throw new Error('Indica el enlace o identificador de una carpeta válida.');
  return id;
}

function _folderDescriptor_(reference) {
  const id = _folderId_(reference), cache = CacheService.getScriptCache();
  const cacheKey = _cacheKey_('folder-' + id), cached = cache.get(cacheKey);
  if (cached) return JSON.parse(cached);
  const resource = Drive.Files.get(id, {supportsAllDrives:true,fields:'id,name,mimeType,webViewLink,capabilities(canAddChildren)'});
  if (resource.mimeType !== DRIVE_FOLDER_MIME) throw new Error('La referencia no corresponde a una carpeta.');
  if (resource.capabilities && resource.capabilities.canAddChildren === false) throw new Error('No tienes permiso para publicar en esa carpeta.');
  const folder = {id:String(resource.id),name:String(resource.name || 'Carpeta de presentaciones'),url:String(resource.webViewLink || 'https://drive.google.com/drive/folders/' + encodeURIComponent(resource.id))};
  cache.put(cacheKey, JSON.stringify(folder), SNAPSHOT_CACHE_SECONDS);
  return folder;
}

function _configuredPublicationFolder_() {
  const id = _property_(NPS_LENS.publicationFolderProperty);
  return id ? _folderDescriptor_(id) : {id:'',name:'',url:''};
}

function getPublicationSettings(adminContext) {
  const viewer = _viewer_(); _assertAdminContext_(viewer, adminContext);
  return _configuredPublicationFolder_();
}

function savePublicationFolder(reference, adminContext) {
  const viewer = _viewer_(); _assertAdminContext_(viewer, adminContext);
  const folder = _folderDescriptor_(reference);
  PropertiesService.getScriptProperties().setProperty(NPS_LENS.publicationFolderProperty, folder.id);
  return folder;
}

function _publicationFolder_() {
  const id = _property_(NPS_LENS.publicationFolderProperty);
  if (!id) throw new Error('Configura primero la carpeta en Configuración > Publicación.');
  return _folderDescriptor_(id);
}

function _publicationCatalog_(latestOnly) {
  const showEvolutionNps = _evolutionNpsVisible_();
  return (latestOnly ? _latestPublications_().filter(_selectablePublication_) : _publicationRows_()).map(item => ({
    scopeKey:item.scopeKey,audienceKey:item.audienceKey,label:[item.ownerSupportCompany,_surveyLabel_(item.surveyType),item.taxonomyChannel,item.year,item.month,item.causalMethodLabel].join(' · '),
    ownerSupportCompany:item.ownerSupportCompany,surveyType:item.surveyType,taxonomyChannel:item.taxonomyChannel,year:item.year,month:item.month,causalMethod:item.causalMethod,
    causalMethodLabel:item.causalMethodLabel,generatedAt:item.generatedAt,presentationUrl:_reportUrl_(item.scopeKey,showEvolutionNps)
  }));
}

function selectPublicationScope(scopeKey, adminContext) {
  const viewer = _viewer_(); _assertAdminContext_(viewer, adminContext);
  const publication = _publicationRows_().find(item => item.scopeKey === String(scopeKey || ''));
  if (!publication) throw new Error('El ámbito seleccionado no está publicado.');
  PropertiesService.getScriptProperties().setProperty(NPS_LENS.selectedScopeProperty, publication.scopeKey);
  return _administration_(publication,viewer);
}

function _importPublicationArchive_(form) {
  const archiveBlob = form && form.publication;
  if (!archiveBlob || typeof archiveBlob.getBytes !== 'function') throw new Error('Selecciona la edición ZIP generada por la aplicación local.');
  return _importPublicationArchiveBlob_(archiveBlob);
}

const NPS_LENS_UPLOAD_CHUNK_BYTES = 192 * 1024;
const NPS_LENS_UPLOAD_SESSION_PREFIX = 'NPS_LENS_UPLOAD_SESSION_';

function beginPublicationUpload(metadata, adminContext) {
  const viewer = _viewer_(); _assertAdminContext_(viewer, adminContext);
  const name = String(metadata && metadata.name || '');
  const size = Number(metadata && metadata.size || 0);
  if (!name.toLowerCase().endsWith('.zip')) throw new Error('La edición debe ser un fichero ZIP.');
  if (!Number.isFinite(size) || size < 1 || size > NPS_LENS.maxPublicationBytes) throw new Error('La edición debe ocupar entre 1 byte y 30 MB.');
  const destination = _publicationFolder_();
  const uploadId = Utilities.getUuid();
  const session = {uploadId,name,size,received:0,chunks:[],destinationId:destination.id,email:viewer.email,createdAt:new Date().toISOString()};
  PropertiesService.getUserProperties().setProperty(NPS_LENS_UPLOAD_SESSION_PREFIX + uploadId, JSON.stringify(session));
  return {uploadId,chunkBytes:NPS_LENS_UPLOAD_CHUNK_BYTES,size};
}

function appendPublicationUploadChunk(uploadId, index, base64Data, adminContext) {
  const viewer = _viewer_(); _assertAdminContext_(viewer, adminContext);
  const session = _publicationUploadSession_(uploadId, viewer);
  const expectedIndex = session.chunks.length;
  if (Number(index) !== expectedIndex) throw new Error('La carga ha llegado fuera de secuencia. Reintenta la publicación.');
  const encoded = String(base64Data || '');
  if (!encoded) throw new Error('Se ha recibido un bloque vacío durante la carga.');
  const bytes = Utilities.base64Decode(encoded);
  if (!bytes.length || bytes.length > NPS_LENS_UPLOAD_CHUNK_BYTES) throw new Error('El tamaño de un bloque de carga no es válido.');
  if (session.received + bytes.length > session.size) throw new Error('La carga supera el tamaño declarado del ZIP.');
  const chunkName = '.nps-lens-upload-' + session.uploadId + '-' + String(expectedIndex).padStart(4,'0') + '.b64';
  const chunkBlob = Utilities.newBlob(encoded, 'text/plain', chunkName);
  const created = Drive.Files.create({name:chunkName,mimeType:'text/plain',parents:[session.destinationId]},chunkBlob,{supportsAllDrives:true,fields:'id'});
  session.chunks.push(String(created.id));
  session.received += bytes.length;
  PropertiesService.getUserProperties().setProperty(NPS_LENS_UPLOAD_SESSION_PREFIX + session.uploadId, JSON.stringify(session));
  return {received:session.received,size:session.size,index:expectedIndex};
}

function commitPublicationUpload(uploadId, adminContext) {
  const viewer = _viewer_(); _assertAdminContext_(viewer, adminContext);
  const session = _publicationUploadSession_(uploadId, viewer);
  try {
    if (session.received !== session.size || !session.chunks.length) throw new Error('La carga está incompleta. Vuelve a seleccionar el ZIP y reintenta.');
    let encoded = '';
    session.chunks.forEach(id => { encoded += DriveApp.getFileById(id).getBlob().getDataAsString('UTF-8'); });
    const archiveBytes = Utilities.base64Decode(encoded);
    if (archiveBytes.length !== session.size) throw new Error('La carga se ha corrompido durante la transferencia. Vuelve a intentarlo.');
    return _importPublicationArchiveBlob_(Utilities.newBlob(archiveBytes,'application/zip',session.name));
  } finally {
    _discardPublicationUploadSession_(session);
  }
}

function abortPublicationUpload(uploadId, adminContext) {
  const viewer = _viewer_(); _assertAdminContext_(viewer, adminContext);
  const session = _publicationUploadSession_(uploadId, viewer, true);
  if (session) _discardPublicationUploadSession_(session);
  return {aborted:Boolean(session)};
}

function _publicationUploadSession_(uploadId, viewer, optional) {
  const id = String(uploadId || '');
  const properties = PropertiesService.getUserProperties();
  const raw = properties.getProperty(NPS_LENS_UPLOAD_SESSION_PREFIX + id);
  if (!raw) { if (optional) return null; throw new Error('La sesión de carga ha caducado. Vuelve a seleccionar el ZIP.'); }
  const session = JSON.parse(raw);
  if (String(session.email || '') !== String(viewer.email || '')) throw new Error('La sesión de carga no pertenece al usuario conectado.');
  return session;
}

function _discardPublicationUploadSession_(session) {
  (session.chunks || []).forEach(id => { try { if (id) DriveApp.getFileById(id).setTrashed(true); } catch(ignore) {} });
  PropertiesService.getUserProperties().deleteProperty(NPS_LENS_UPLOAD_SESSION_PREFIX + session.uploadId);
}

function _importPublicationArchiveBlob_(archiveBlob) {
  const viewer = _viewer_(); _assertAdmin_(viewer);
  const lock = LockService.getScriptLock();
  lock.waitLock(30000);
  try {
    _clearPublicationCache_();
    return _storePublicationArchive_(archiveBlob, viewer);
  } finally { lock.releaseLock(); }
}

function _storePublicationArchive_(archiveBlob, viewer) {
  const archiveName = String(archiveBlob.getName() || 'publicacion.zip'), archiveBytes = archiveBlob.getBytes();
  if (!archiveName.toLowerCase().endsWith('.zip')) throw new Error('La edición debe ser un fichero ZIP.');
  if (!archiveBytes.length || archiveBytes.length > NPS_LENS.maxPublicationBytes) throw new Error('La edición debe ocupar entre 1 byte y 30 MB.');
  const members = Utilities.unzip(Utilities.newBlob(archiveBytes,'application/zip',archiveName));
  const editionBlob = members.find(blob => blob.getName() === 'publication.json');
  const reports = members.filter(blob => blob.getName().toLowerCase().endsWith('.pptx'));
  if (!editionBlob) throw new Error('La edición debe contener publication.json.');
  const edition = _validateArchive_(JSON.parse(editionBlob.getDataAsString('UTF-8')));
  const reportName = String(edition.manifest.report || '');
  const compactReportName = String(edition.manifest.report_without_evolution || '');
  const reportBlob = reports.find(blob => blob.getName() === reportName);
  const compactReportBlob = reports.find(blob => blob.getName() === compactReportName);
  if (!reportName || !compactReportName || reportName === compactReportName || !reportBlob || !compactReportBlob || reports.length !== 2) {
    throw new Error('Las presentaciones PPTX no coinciden con el manifiesto de la edición.');
  }
  if (_publicationRows_().some(item => item.scopeKey === edition.scope.key)) {
    throw new Error('Esta edición ya está publicada. Genera un nuevo snapshot para actualizar el ámbito.');
  }
  const destination = _publicationFolder_();
  const shellProperty = _publicationShellProperty_(edition.scope.key);
  const compactPptxProperty = _compactPptxProperty_(edition.scope.key);
  const compactSlidesProperty = _compactSlidesProperty_(edition.scope.key);
  const previousSelectedScope = _property_(NPS_LENS.selectedScopeProperty);
  const metadata=_surveyMetadata_(edition.scope.owner_support_company,edition.scope);
  const newsletterInsight = JSON.stringify({..._newsletterInsight_(edition),survey_type:metadata.surveyType,taxonomy_channel:metadata.taxonomyChannel});
  let shellFileId='', pptxFileId='', slidesFileId='', compactPptxFileId='', compactSlidesFileId='', committed=false;
  try {
    const shellText = JSON.stringify(edition);
    const shellBytes = Utilities.gzip(Utilities.newBlob(shellText,'application/json')).getBytes();
    const shellBlob = Utilities.newBlob(shellBytes,'application/gzip','nps-lens-'+edition.scope.key+'-web.json.gz');
    shellFileId = String(Drive.Files.create({name:shellBlob.getName(),mimeType:'application/gzip',parents:[destination.id]},shellBlob,{supportsAllDrives:true,fields:'id'}).id);
    pptxFileId = String(Drive.Files.create({name:reportBlob.getName(),mimeType:'application/vnd.openxmlformats-officedocument.presentationml.presentation',parents:[destination.id]},reportBlob,{supportsAllDrives:true,fields:'id'}).id);
    slidesFileId = String(Drive.Files.create({name:reportBlob.getName().replace(/\.pptx$/i,''),mimeType:'application/vnd.google-apps.presentation',parents:[destination.id]},reportBlob,{supportsAllDrives:true,fields:'id'}).id);
    if (!slidesFileId) throw new Error('Google Drive no ha confirmado la presentación nativa.');
    compactPptxFileId = String(Drive.Files.create({name:compactReportBlob.getName(),mimeType:'application/vnd.openxmlformats-officedocument.presentationml.presentation',parents:[destination.id]},compactReportBlob,{supportsAllDrives:true,fields:'id'}).id);
    compactSlidesFileId = String(Drive.Files.create({name:compactReportBlob.getName().replace(/\.pptx$/i,''),mimeType:'application/vnd.google-apps.presentation',parents:[destination.id]},compactReportBlob,{supportsAllDrives:true,fields:'id'}).id);
    if (!compactSlidesFileId) throw new Error('Google Drive no ha confirmado la presentación compacta.');
    const s=edition.scope,row=[s.key,s.audience_key,s.owner_support_company,s.year,s.month,s.causal_method,s.causal_method_label,shellFileId,pptxFileId,slidesFileId,newsletterInsight,edition.generated_at,new Date(),viewer.email];
    const sheet=_sheet_(NPS_LENS.publicationsSheet);
    const properties = PropertiesService.getScriptProperties();
    properties.setProperties({[shellProperty]:shellFileId,[NPS_LENS.selectedScopeProperty]:s.key});
    properties.setProperty(compactPptxProperty,compactPptxFileId);
    properties.setProperty(compactSlidesProperty,compactSlidesFileId);
    sheet.appendRow(row);
    committed = true; _clearPublicationCache_();
    _cacheEncodedSnapshot_(shellFileId, Utilities.base64EncodeWebSafe(shellBytes));
  } catch(error) {
    if (!committed) {
      const properties = PropertiesService.getScriptProperties();
      properties.deleteProperty(shellProperty);
      properties.deleteProperty(compactPptxProperty);
      properties.deleteProperty(compactSlidesProperty);
      if(previousSelectedScope) properties.setProperty(NPS_LENS.selectedScopeProperty,previousSelectedScope); else properties.deleteProperty(NPS_LENS.selectedScopeProperty);
      [shellFileId,pptxFileId,slidesFileId,compactPptxFileId,compactSlidesFileId].forEach(id=>{try{if(id)DriveApp.getFileById(id).setTrashed(true);}catch(ignore){}});
    }
    throw error;
  }
  return _administration_({scopeKey:edition.scope.key,generatedAt:edition.generated_at,slidesFileId}, viewer);
}

function _reportUrl_(scopeKey, showEvolutionNps) {
  const publication = _publicationByKey_(scopeKey);
  if (!publication) return '';
  const compactId = _property_(_compactSlidesProperty_(publication.scopeKey));
  const slidesId = showEvolutionNps ? publication.slidesFileId : compactId;
  return slidesId ? 'https://docs.google.com/presentation/d/' + encodeURIComponent(slidesId) + '/edit' : '';
}
