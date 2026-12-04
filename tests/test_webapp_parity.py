from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_apps_script_webapp_preserves_local_navigation_and_causal_detail() -> None:
    local = (ROOT / "frontend" / "src" / "App.tsx").read_text(encoding="utf-8")
    web = (ROOT / "webapp" / "apps-script" / "App.html").read_text(encoding="utf-8")
    shared_views = [
        "Evolución NPS",
        "Comentarios",
        "Evidencia Helix ↔ VoC",
        "Evolución",
        "NPS vs detractores",
        "Brechas NPS",
        "Comparativas cruzadas",
        "Qué dicen los clientes",
    ]
    for label in shared_views:
        assert label.casefold() in local.casefold()
        assert label.casefold() in web.casefold()
    summary_block = local[local.index("const SUMMARY_TABS") : local.index("const NPS_TABS")]
    comments_block = local[local.index("const NPS_TABS") : local.index("const DATA_TABS")]
    assert summary_block.index('{ id: "volume-mix"') < summary_block.index('{ id: "cohorts"')
    assert comments_block.index('{ id: "topics"') < comments_block.index('{ id: "gaps"')
    assert '{ id: "comparison"' not in comments_block
    assert 'id: "cohorts"' not in comments_block
    assert "opportunities" not in comments_block
    assert web.index("['topics','Qué dicen los clientes']") < web.index("['gaps','Brechas NPS']")
    assert "['comparison'" not in web
    assert "['opportunities'" not in web
    assert "Oportunidades priorizadas" not in web
    assert "comments.gaps?.[state.scoreChannel]?.[state.gapDimension]" in web
    assert "comments.gaps?.[state.scoreChannel]?.[state.npsGroup]" not in web
    assert "state.view!=='gaps'&&rows(controls.groups).length" in web
    assert "['volume-mix','Cómo y cuándo lo dicen'],['cohorts','Comparativas cruzadas']" in web
    assert "readonlyField('Canal',channelLabel(cohorts.analysis_channel" in web
    assert "readonlyField('Canal',state.scoreChannel)" not in web
    for causal_detail in ("Evidencia Helix", "Comentarios"):
        assert causal_detail in web
    assert "Voz del cliente (" not in web
    for gap_column in (
        "Peso en la muestra",
        "Total opiniones [",
        "Opiniones detractoras [",
        "% promotor [",
        "% detractor [",
        "NPS [",
    ):
        assert gap_column in web
    for removed_detail in ("Ficha cuantitativa", "Heat map", "Changepoints + lag", "Lag en días"):
        assert removed_detail not in web
    for navigation in ("Anterior", "Ver siguiente", "scenarioIndex", "data-scenario-step"):
        assert navigation in web
    assert "rows(cards).map" not in web


def test_public_webapp_has_static_comment_filters_and_admin_is_explicit() -> None:
    web = (ROOT / "webapp" / "apps-script" / "App.html").read_text(encoding="utf-8")
    assert "data-filter" not in web
    assert "comments-channel" in web
    assert "comments-group" in web
    assert "comments-dimension" in web
    assert 'id="activity-filters"' in web
    assert "mountAdminFilters('activity-filters'" in web
    assert "activity-days" not in web  # El selector antiguo se sustituyó por filtros comunes.
    assert "Newsletter" in web
    assert "Telemetría" in web
    assert "if(viewer.isAdmin)" in "".join(web.split())
    assert "audiencia BUUG/N1" not in web
    assert "Suscripciones del equipo" in web
    assert 'id="newsletter-test-form"' in web
    assert 'id="recipient-filters"' in web
    assert "mountAdminFilters('recipient-filters'" in web


def test_public_webapp_renders_every_local_rationale_from_the_snapshot() -> None:
    web = (ROOT / "webapp" / "apps-script" / "App.html").read_text(encoding="utf-8")

    for payload_field in (
        "period?.note",
        "daily_explanation_bullets",
        "topic.insights",
        "narrative.metrics",
        "situation.metadata",
        "situation.note",
        "entity.kpis",
        "situation.evidence",
    ):
        assert payload_field in web

    assert "data-scenario-detail" in web
    assert "data-deep-detail" not in web
    assert "data-evidence-view" in web
    assert "Asociaciones temporales observadas" not in web


def test_admin_navigation_and_activity_are_centralized() -> None:
    app = (ROOT / "webapp" / "apps-script" / "App.html").read_text(encoding="utf-8")
    index = (ROOT / "webapp" / "apps-script" / "Index.html").read_text(encoding="utf-8")
    design = (ROOT / "webapp" / "apps-script" / "DesignSystem.html").read_text(encoding="utf-8")

    assert "['business','Configuración de negocio']" in app
    assert "['subscribers','Suscripciones']" in app
    assert "['health','Panel de control']" in app
    assert 'id="primary-nav"' in index
    assert "Adopción" in app
    assert "['evolution','Evolución NPS']" in app
    assert "admin-business-catalog" in app
    assert 'class="settings-page"' in app
    assert 'class="settings-tabs"' not in app
    assert "activity-metrics" in app
    assert "saveEvolutionNpsSettings" in app
    assert "Enviar prueba" in app
    assert "recordActivityEvents" in app
    assert "recordTelemetry" not in app
    assert ".main-nav .nav-utility-start" in design
    assert 'class="nav-button nav-utility-start"' in app
    assert ".report-slot" not in design
    primary_nav = (ROOT / "frontend" / "src" / "components" / "PrimaryNav.tsx").read_text(
        encoding="utf-8"
    )
    assert 'className="nav-button nav-utility-start"' in primary_nav
    assert (
        ".settings-page{display:flex;flex-direction:column;"
        "gap:var(--space-3);min-width:0;width:100%}" in design
    )
    assert ".settings-tabs{" not in design
    assert ".activity-metrics{grid-column:1/-1}" in design


def test_initial_administrator_is_resolved_without_runtime_identity_inference() -> None:
    config = (ROOT / "webapp" / "apps-script" / "00_Config.gs").read_text(encoding="utf-8")
    webapp = (ROOT / "webapp" / "apps-script" / "60_WebApp.gs").read_text(encoding="utf-8")
    index = (ROOT / "webapp" / "apps-script" / "Index.html").read_text(encoding="utf-8")

    assert "Session.getActiveUser" in config
    assert "initialAdmin: 'felix.delbarrio@bbva.com'" in config
    assert "configuredAdmin || initialAdmin" in config
    assert "Session.getEffectiveUser" not in config
    assert "adminSource" in config
    assert "template.adminBodyClass" in webapp
    assert "template.accessRole" in webapp
    assert "template.appVersion" in webapp
    assert 'data-access-role="<?= accessRole ?>"' in index
    assert 'data-app-version="<?= appVersion ?>"' in index
