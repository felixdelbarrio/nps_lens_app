from __future__ import annotations

import json
import re
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

from nps_lens.platform.webapp_preview import build_preview, extract_report, load_publication


def test_webapp_preview_loads_publication_and_embedded_report(tmp_path: Path) -> None:
    archive_path = tmp_path / "nps-lens-publicacion-20260827-100000.zip"
    publication = {
        "schema_version": "5.0",
        "generated_at": "2026-08-27T08:00:00Z",
        "filters": {"service_origin": "BBVA México", "month": "03"},
        "screens": {"dashboard": {}, "linking": {}, "data": {}},
        "manifest": {"report": "informe-ejecutivo.pptx"},
    }
    with ZipFile(archive_path, "w", compression=ZIP_DEFLATED) as archive:
        archive.writestr("publication.json", json.dumps(publication))
        archive.writestr("informe-ejecutivo.pptx", b"PPTX")

    payload = load_publication(archive_path)
    output = tmp_path / "preview"
    report_url = extract_report(archive_path, output, payload)
    target = build_preview(Path("webapp/apps-script"), output, payload, report_url=report_url)

    html = target.read_text(encoding="utf-8")
    assert report_url == "informe-ejecutivo.pptx"
    assert (output / report_url).read_bytes() == b"PPTX"
    assert '"reportUrl":"informe-ejecutivo.pptx"' in html
    assert 'data-access-role="admin"' in html
    assert 'data-app-version="local"' in html
    assert "Validar y cargar" in html
    assert "Descargar diagnóstico JSON" in html


def test_apps_script_uses_archive_import_without_manual_drive_ids() -> None:
    publication_source = Path("webapp/apps-script/10_Publication.gs").read_text(encoding="utf-8")
    app_source = Path("webapp/apps-script/App.html").read_text(encoding="utf-8")

    assert "function _importPublicationArchive_(form)" in publication_source
    assert "setPublishedEditionFiles" not in publication_source
    assert "edition-file" not in app_source
    assert "report-file" not in app_source
    assert "'owner_support_company'" in publication_source
    assert "'buug'" not in publication_source


def test_apps_script_converts_report_and_supports_admin_operations() -> None:
    root = Path("webapp/apps-script")
    publication = (root / "10_Publication.gs").read_text(encoding="utf-8")
    activity = (root / "20_Activity.gs").read_text(encoding="utf-8")
    config = (root / "00_Config.gs").read_text(encoding="utf-8")
    administration = (root / "30_Administration.gs").read_text(encoding="utf-8")
    newsletter = (root / "40_Newsletter.gs").read_text(encoding="utf-8")
    manifest = json.loads((root / "appsscript.json").read_text(encoding="utf-8"))

    assert "application/vnd.google-apps.presentation" in publication
    assert "SlidesApp" not in publication
    assert "function getActivityReport(request, adminContext)" in activity
    assert "user_email" in activity
    assert "initialAdmin" in config
    assert "_assertAdmin_(viewer)" in administration
    assert "function diagnoseNpsLensAccess_()" in administration
    assert "ScriptApp.requireAllScopes" in administration
    assert "configuredAdmins || viewer.email" in administration
    assert "SpreadsheetApp.create('EDC NPS Lens · Administración')" in administration
    assert "console.log(JSON.stringify(result))" in administration
    assert "function testNewsletter(scopeKey, adminContext)" in newsletter
    assert "saveNewsletterRecipient" in newsletter
    assert "filter(item => item.active)" in newsletter
    assert "newsletterFrom: 'nps-lens.group@bbva.com'" in config
    assert "newsletterSenderName: 'EDC NPS Lens'" in config
    assert "Gmail.Users.Settings.SendAs.list('me')" in newsletter
    assert re.search(r"Gmail\.Users\.Messages\.send\(\s*\{raw\}\s*,\s*'me'\s*\)", newsletter)
    assert "MailApp.sendEmail" not in newsletter
    assert [
        service["serviceId"] for service in manifest["dependencies"]["enabledAdvancedServices"]
    ] == ["drive", "gmail"]
    assert "https://www.googleapis.com/auth/gmail.send" in manifest["oauthScopes"]
    assert "https://www.googleapis.com/auth/presentations" not in manifest["oauthScopes"]


def test_telemetry_driven_optimizations_avoid_redundant_drive_and_sheet_reads() -> None:
    root = Path("webapp/apps-script")
    publication = (root / "10_Publication.gs").read_text(encoding="utf-8")
    activity = (root / "20_Activity.gs").read_text(encoding="utf-8")
    webapp = (root / "60_WebApp.gs").read_text(encoding="utf-8")
    newsletter = (root / "40_Newsletter.gs").read_text(encoding="utf-8")
    app = (root / "App.html").read_text(encoding="utf-8")

    assert "function getReportUrl()" not in publication
    assert "https://docs.google.com/presentation/d/" in publication
    assert "_publishedEdition_" not in publication
    assert "_loadSnapshot_" in publication
    assert "Utilities.gzip" in publication
    assert "Utilities.newBlob(bytes, 'application/gzip', 'snapshot.json.gz')" in publication
    assert "Utilities.ungzip(Utilities.newBlob(bytes))" not in publication
    assert "function _datasetSnapshot_" not in publication
    assert "edition.snapshots.data" not in publication
    assert "_validateArchive_" in publication
    assert "'v' + NPS_LENS.version" in activity
    assert "event.occurredAt" in activity
    assert "serverP95Ms" in activity and "renderP95Ms" in activity
    assert "slowCalls" in activity
    assert "performanceEvents" in activity
    assert "row[3] === 'server_call' || row[3] === 'snapshot_load'" in activity
    assert "function exportActivityReport" not in activity
    assert "function getNewsletterSettings" not in newsletter
    assert "function getNewsletterWorkspace" in newsletter
    assert "_reportUrl_(publication.scopeKey, showEvolutionNps)" in newsletter
    assert "_presentationEntryUrl_" not in publication
    assert "function _compactSlidesProperty_(scopeKey)" in publication
    assert "report_without_evolution" in publication
    assert "showEvolutionNps ? publication.slidesFileId : compactId" in publication
    assert "reports.length !== 2" in publication
    assert "_configuredPublicationFolder_" not in newsletter
    assert "let activityCache" in app
    assert "downloadActivityReport" in app
    assert "exportActivityReport" not in app
    assert "updateReportLink(viewer.reportUrl);" in app
    assert "viewer.shellDeferred = Boolean(publication)" in webapp
    assert "function getPublishedShell(" in webapp
    assert "event.parameter.presentation === '1'" not in webapp
    assert (
        "viewer.reportUrl = publication ? _reportUrl_(publication.scopeKey,viewer.evolutionNpsVisible) : ''"
        in webapp
    )
    assert "viewer.evolutionNpsVisible = _evolutionNpsVisible_()" in webapp
    assert "_encodedSnapshot_" in webapp
    assert "DecompressionStream" in app
    assert "snapshot_load" in app
    assert "viewer.causalMethodLocked ? [] : _publicationCatalog_(true)" in webapp
    assert "_webShellProjection_" in publication
    assert "NPS_LENS_SHELL_" in publication
    assert "function getPublishedDataset(" not in webapp
    assert "offset, limit" not in webapp
    assert "getPublishedDataset" not in app
    assert "rpc('getPublicationCatalog')" not in app
    assert "rpc('getAdministration')" not in app
    assert "Promise.all([rpc('getNewsletter" not in app
    assert "saveEvolutionNpsSettings" in app
    assert "importPublicationArchive','ok'" in app
    assert "beginPublicationUpload" in publication
    assert "appendPublicationUploadChunk" in publication
    assert "commitPublicationUpload" in publication
    assert "bytesToBase64" in app
    assert "importPublicationArchive(form)" not in app
    assert "['publication','Publicación']" in app
    assert "function getPublicationSettings" in publication
    assert "_cacheKey_" in publication and "_cacheKey_" in activity and "_cacheKey_" in newsletter
    assert app.strip().endswith("</script>")
    assert "plotly-cartesian-2.35.2.min.js" in (root / "Index.html").read_text(encoding="utf-8")


def test_evolution_visibility_save_updates_webapp_without_reloading_apps_script_iframe() -> None:
    root = Path("webapp/apps-script")
    app = (root / "App.html").read_text(encoding="utf-8")
    administration = (root / "30_Administration.gs").read_text(encoding="utf-8")

    assert "location.reload()" not in app
    assert "function applyEvolutionNpsVisibility(result)" in app
    assert "insightSections.splice(summaryIndex,1)" in app
    assert "insightSections.unshift(['summary','Evolución NPS'])" in app
    assert "publication.scope?.key||viewer.scopeKey||''" in app
    assert "applyEvolutionNpsVisibility(value)" in app
    assert "button.disabled=false" in app
    assert "function saveEvolutionNpsSettings(visible, scopeKey, adminContext)" in administration
    save_body = administration.split("function saveEvolutionNpsSettings", 1)[1].split(
        "function getAdministration", 1
    )[0]
    assert "const savedVisible = visible !== false" in save_body
    assert "_evolutionNpsVisible_()" not in save_body
    assert save_body.index("const reportUrl =") < save_body.index("setProperty(")
    assert "return {visible:savedVisible,reportUrl}" in save_body


def test_publication_import_preserves_global_evolution_visibility() -> None:
    publication = Path("webapp/apps-script/10_Publication.gs").read_text(encoding="utf-8")
    start = publication.index("function _importPublicationArchive_")
    end = publication.index("function _reportUrl_", start)
    import_body = publication[start:end]

    assert "evolutionNpsVisibleProperty" not in import_body
    assert "NPS_LENS_EVOLUTION_NPS_VISIBLE" not in import_body


def test_newsletter_locks_the_published_causal_method() -> None:
    root = Path("webapp/apps-script")
    webapp = (root / "60_WebApp.gs").read_text(encoding="utf-8")
    newsletter = (root / "40_Newsletter.gs").read_text(encoding="utf-8")
    app = (root / "App.html").read_text(encoding="utf-8")

    assert "?source=newsletter&scope=" in newsletter
    assert "viewer.causalMethodLocked" in webapp
    assert "return viewer.causalMethodLocked?[current]" in app
    assert "if(geographyLoading||viewer.causalMethodLocked||" in app


def test_newsletter_and_webapp_are_responsive_on_mobile() -> None:
    project_root = Path(__file__).resolve().parents[1]
    root = project_root / "webapp" / "apps-script"
    index = (root / "Index.html").read_text(encoding="utf-8")
    design = (root / "DesignSystem.html").read_text(encoding="utf-8")
    newsletter = (root / "40_Newsletter.gs").read_text(encoding="utf-8")
    archive_builder = (project_root / "src" / "nps_lens" / "platform" / "publication.py").read_text(
        encoding="utf-8"
    )

    assert (
        'name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover"' in index
    )
    mobile = re.search(
        r"@media\s*\(\s*max-width:\s*780px\s*\)\s*\{(.*?)^\}",
        design,
        flags=re.DOTALL | re.MULTILINE,
    )
    assert mobile is not None, "Missing shared WebApp mobile breakpoint"
    mobile_css = mobile.group(1)
    assert re.search(r"html\s*\{[^}]*\bmin-width:\s*0\s*[;}]", mobile_css)
    assert ".table-scroll{min-width:0;max-width:100%;width:100%;overflow:auto" in design
    assert re.search(r"\.record-table-shell\s*\{[^}]*\boverflow:\s*visible\s*[;}]", mobile_css)
    label_rule = r"\.record-table\s+\.record-label\s*\{[^}]*\bdisplay:\s*block\s*[;}]"
    assert re.search(label_rule, mobile_css)
    assert 'class="email-card"' in newsletter
    assert 'class="quote-table"' in newsletter
    assert "@media only screen and (max-width:600px)" in newsletter
    assert 'class="email-card"' in archive_builder
    assert 'class="quote-table"' in archive_builder
    assert "@media only screen and (max-width:600px)" in archive_builder


def test_newsletter_is_short_and_uses_the_evolution_toggle_for_its_headline() -> None:
    project_root = Path(__file__).resolve().parents[1]
    newsletter = (project_root / "webapp" / "apps-script" / "40_Newsletter.gs").read_text(
        encoding="utf-8"
    )
    publication_renderer = (
        project_root / "src" / "nps_lens" / "platform" / "publication.py"
    ).read_text(encoding="utf-8")

    assert "const content = _newsletterContent_(insight, showEvolutionNps);" in newsletter
    assert (
        "_newsletterHtml_(insight,reportUrl,publication.scopeKey,showEvolutionNps,"
        "publication.ownerSupportCompany,item,images)"
        in newsletter
    )
    assert (
        "_newsletterPlain_(insight,reportUrl,publication.scopeKey,showEvolutionNps,"
        "publication.ownerSupportCompany,item)"
        in newsletter
    )
    for removed_heading in (
        "Lo que debes saber",
        "Principal foco ·",
        "De la voz del cliente a la operación",
    ):
        assert removed_heading not in newsletter
        assert removed_heading not in publication_renderer
    assert "La voz del cliente" in newsletter
    assert "insight.signals_title" in newsletter
    assert "insight.signals_basis" in newsletter
    assert newsletter.index("Ver análisis completo</a>") < newsletter.index(
        "Explorar EDC NPS Lens</a>"
    )
    assert "background:#001391;color:#fff" in newsletter
    assert "background:#004481;color:#fff" in newsletter


def test_presentation_links_point_directly_to_google_slides() -> None:
    root = Path(__file__).resolve().parents[1] / "webapp" / "apps-script"
    publication = (root / "10_Publication.gs").read_text(encoding="utf-8")
    administration = (root / "30_Administration.gs").read_text(encoding="utf-8")
    newsletter = (root / "40_Newsletter.gs").read_text(encoding="utf-8")
    webapp = (root / "60_WebApp.gs").read_text(encoding="utf-8")

    combined = publication + administration + newsletter + webapp
    assert "_presentationEntryUrl_" not in combined
    assert "presentation=1" not in combined
    assert "window.top.location.replace" not in combined
    assert "https://docs.google.com/presentation/d/" in publication
    assert "const reportUrl = _reportUrl_(publication.scopeKey, showEvolutionNps);" in newsletter


def test_admin_cleanup_trashes_every_publication_artifact_and_invalidates_caches() -> None:
    setup = Path("webapp/apps-script/90_Setup.gs").read_text(encoding="utf-8")

    assert "function clearNpsLensCachesAndReports_()" in setup
    assert "_assertAdmin_(viewer)" in setup
    assert "item.snapshotFileId" in setup
    assert "item.pptxFileId" in setup
    assert "item.slidesFileId" in setup
    assert "_compactPptxProperty_" in setup
    assert "_compactSlidesProperty_" in setup
    assert "setTrashed(true)" in setup
    assert "cacheEpochProperty" in setup


def test_report_link_uses_allowlisted_google_slides_url_before_dom_assignment() -> None:
    app = Path("webapp/apps-script/App.html").read_text(encoding="utf-8")

    assert "function safePresentationUrl(value)" in app
    assert "prefix='https://docs.google.com/presentation/d/'" in app
    assert "if(!url.startsWith(prefix))return ''" in app
    assert "/^[A-Za-z0-9_-]+$/" in app
    assert "prefix+encodeURIComponent(id)+'/edit'" in app
    assert "reportLink.href=viewer.reportUrl" not in app
    assert "$('report-link').href=viewer.reportUrl" not in app
    assert "const reportUrl=safePresentationUrl(value),reportLink=" in app
    assert "updateReportLink(viewer.reportUrl);" in app
    assert "reportLink.removeAttribute('href')" in app
