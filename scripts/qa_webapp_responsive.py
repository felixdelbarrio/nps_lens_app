"""Synthetic Chromium smoke checks; run after regenerating BrandIdentity.

Requires the Python Playwright package and a Chromium installation. No production
services or real customer records are used. Set PLOTLY_JS to the local path of
the Plotly bundle to exercise real charts and resizing without CDN access.
"""

import json
import os
import re
import shutil
from pathlib import Path

from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1]
WEB = ROOT / "webapp/apps-script"
BRAND = {
    "product": "EDC NPS Lens",
    "initiative": "bIA",
    "initiative_name": "Banca Inteligente y Autónoma",
    "initiative_credit": "Impulsado por",
}


def template(plotly=False):
    """Expand Apps Script includes; optionally retain the intercepted Plotly script."""
    index = (WEB / "Index.html").read_text(encoding="utf-8")
    index = re.sub(
        r"<\?!=\s*include\('([^']+)'\)\s*\?>",
        lambda match: (WEB / (match[1] + ".html")).read_text(encoding="utf-8"),
        index,
    )
    if not plotly:
        index = re.sub(r'<script src="https://cdn.plot.ly/[^>]+></script>', "", index)
    return re.sub(r"<\?= BRAND\.([^ ]+) \?>", lambda match: BRAND.get(match[1], ""), index)


def result(index, publication, viewer):
    admin = viewer["isAdmin"]
    return (
        index.replace("<?!= publicationJson ?>", json.dumps(publication, ensure_ascii=False))
        .replace("<?!= viewerJson ?>", json.dumps(viewer, ensure_ascii=False))
        .replace("<?= adminBodyClass ?>", "is-admin" if admin else "")
        .replace("<?= accessRole ?>", "admin" if admin else "viewer")
        .replace("<?= appVersion ?>", "qa")
    )


def assert_no_overflow(page, width, route):
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth+1"), (
        width,
        route,
        page.evaluate("document.documentElement.scrollWidth"),
        page.evaluate(
            """[...document.querySelectorAll('body *')]
            .filter(e=>e.scrollWidth>e.clientWidth+1&&getComputedStyle(e).overflowX==='visible')
            .slice(0,30).map(e=>[e.tagName,e.className,e.clientWidth,e.scrollWidth,e.innerText?.slice(0,60)])"""
        ),
    )
    if width <= 780:
        overflowing = page.evaluate(
            """[...document.querySelectorAll('.record-table-shell,.record-table,.chart,.plotly-graph,.hero-banner,.spotlight-card,.metric-card,.main-nav,.nav-button')]
            .filter(e=>e.getClientRects().length && e.scrollWidth>e.clientWidth+2)
            .map(e=>[e.className,e.clientWidth,e.scrollWidth])"""
        )
        assert not overflowing, (width, route, overflowing)


CATEGORIES = [
    "Transferencias nacionales pendientes de autorización",
    "Consulta de extractos y movimientos de cuentas",
    "Error al acceder a la aplicación de empresas",
    "Firma mancomunada de operaciones pendientes",
    "Acceso con certificado digital de empresa",
    "Problemas con la descarga de justificantes",
]
BAR = {
    "data": [{"type": "bar", "orientation": "h", "x": [2, 4, 6, 8, 10, 12], "y": CATEGORIES}],
    "layout": {
        "width": 1100,
        "height": 360,
        "showlegend": False,
        "xaxis": {"title": {"text": "Comentarios del grupo seleccionado (n)"}},
        "yaxis": {"categoryorder": "array", "categoryarray": CATEGORIES},
    },
}
LINE = {
    "data": [
        {
            "type": "scatter",
            "mode": "lines+markers",
            "name": "NPS",
            "x": ["2026-11-01", "2026-11-15", "2026-11-30"],
            "y": [12, 35, 38],
        },
        {
            "type": "scatter",
            "mode": "lines+markers",
            "name": "% detractores",
            "x": ["2026-11-01", "2026-11-15", "2026-11-30"],
            "y": [28, 22, 18],
            "yaxis": "y2",
        },
    ],
    "layout": {
        "width": 960,
        "height": 320,
        "xaxis": {"type": "date", "title": "Día"},
        "yaxis": {"title": "NPS (pp)"},
        "yaxis2": {"title": "% detractores", "overlaying": "y", "side": "right"},
        "legend": {"orientation": "h", "y": 1.18},
    },
}
HEATMAP = {
    "data": [
        {
            "type": "heatmap",
            "x": ["Alta de usuarios", "Transferencias", "Documentación", "Autorizaciones"],
            "y": CATEGORIES,
            "z": [[1, 2, 3, 4]] * len(CATEGORIES),
            "coloraxis": "coloraxis",
        }
    ],
    "layout": {
        "width": 1100,
        "height": 420,
        "showlegend": False,
        "xaxis": {"title": "Subpalanca"},
        "yaxis": {"title": "Palanca"},
        "coloraxis": {
            "cmin": 0,
            "cmax": 10,
            "colorbar": {"title": "Score", "tickvals": [0, 2, 6, 8, 10]},
        },
    },
}
LONG_TEXT = (
    "Comentario sintético con una explicación completa y un identificador largo: "
    + "ABCDEFGHIJ" * 12
)

FIXTURE = {
    "generated_at": "2026-11-30T12:00:00Z",
    "filters": {"service_origin": "BBVA España", "year": "2026", "month": "11"},
    "scope": {"key": "qa", "causal_method_label": "Journeys"},
    "screens": {
        "dashboard": {
            "context_label": "Noviembre 2026",
            "metric_basis": "calendar_month_v1",
            "scope": {
                "cumulative": {
                    "label": "Datos acumulados hasta Noviembre 2026",
                    "kpis": {
                        "comments": 20,
                        "nps_average": 7.5,
                        "detractor_count": 4,
                        "promoter_count": 11,
                    },
                },
                "period": {
                    "label": "Noviembre 2026",
                    "base_label": "Octubre 2026",
                    "kpis": {"comments": 20, "classic_nps": 35},
                },
            },
            "kpis": {"comments": 20, "classic_nps": 35},
            "overview": {
                "period_aggregates_figure": LINE,
                "daily_kpis_figure": LINE,
                "daily_mix_figure": LINE,
                "daily_volume_mix_figure": LINE,
            },
            "cohorts": {
                "figure": HEATMAP,
                "row_dimension": "Palanca",
                "column_dimension": "Subpalanca",
            },
        },
        "comments": {
            "controls": {
                "channels": ["Todos", "Web", "App"],
                "groups": ["Todos", "Detractores", "Promotores"],
                "dimensions": ["Palanca", "Subpalanca"],
                "defaults": {"channel": "Web", "group": "Detractores", "dimension": "Palanca"},
            },
            "topics": {
                "Web": {
                    "Detractores": {
                        "scope": {"title": "Problemas de acceso", "count_label": "Opiniones"},
                        "figure": BAR,
                        "rows": [
                            {"n": 3, "top_terms": ["Acceso"], "examples": [LONG_TEXT]},
                        ],
                        "insights": ["Racional de prueba"],
                    },
                },
            },
        },
        "linking": {
            "available": True,
            "entity_summary": {
                "figure": BAR,
                "title": "Detalle de evidencia",
                "table": [{"Journey": CATEGORIES[0], "Evidencia": LONG_TEXT}],
            },
            "situation": {
                "narrative": {
                    "title": "Evidencia observada",
                    "metrics": [
                        {
                            "label": "Método de agrupación",
                            "value": "Journeys de detracción",
                            "hint": LONG_TEXT,
                        }
                    ]
                    + [{"label": "Comentarios enlazados", "value": i} for i in range(1, 6)],
                },
                "evidence": {"rows": [{"NPS Topic": "Acceso", "Comentario": "Ejemplo sintético"}]},
            },
            "scenarios": {
                "cards": [
                    {
                        "title": "Prueba de escenario con descripción larga",
                        "statement": LONG_TEXT,
                        "identity_rows": [{"label": "Palanca funcional", "value": LONG_TEXT}],
                        "spotlight_metrics": [
                            {"label": f"Indicador {i}", "value": i} for i in range(6)
                        ],
                        "incident_records": [{"incident_id": "INC123", "summary": "Prueba"}],
                        "comment_records": [{"comment_id": "QA123", "comment": "Prueba"}],
                    },
                ],
            },
        },
        "data": {
            "nps": {
                "rows": [
                    {
                        "ID": "QA",
                        "Comentario": LONG_TEXT,
                        "Palanca": CATEGORIES[0],
                        "Fecha": "2026-11-30",
                        "Score": 3,
                    }
                ]
            },
            "helix": {"rows": []},
        },
    },
}


def load(page, index, path):
    page.goto("about:blank")
    url, _, hash_ = path.partition("#")
    if hash_:
        page.evaluate("(hash)=>location.hash=hash", hash_)
    viewer = {
        "isAdmin": url.endswith("/admin"),
        "local": True,
        "evolutionNpsVisible": not url.endswith("/hidden"),
        "scopeKey": "qa",
        "reportUrl": "",
        "publicationCatalog": [],
    }
    page.set_content(result(index, FIXTURE, viewer), wait_until="domcontentloaded")
    page.wait_for_selector("#primary-nav button", state="visible")


def check_reader(page, index, width):
    page.set_viewport_size({"width": width, "height": 900})
    load(page, index, "/reader")
    assert page.locator("#admin-nav").count() == 0
    if width <= 780:
        assert page.locator("#primary-nav").evaluate("e=>getComputedStyle(e).position") == "fixed"
        assert page.locator("#primary-nav button").evaluate_all(
            "es=>es.every(e=>parseFloat(getComputedStyle(e).fontSize)>=12 && e.getBoundingClientRect().height>=44)"
        )
    for route in ("summary", "nps-analysis", "linking"):
        page.locator(f'#primary-nav [data-view="{route}"]').click()
        assert page.locator("#content .error").count() == 0, (
            route,
            page.locator("#content").inner_text()[:250],
        )
        assert_no_overflow(page, width, route)
    page.locator('#primary-nav [data-view="linking"]').click()
    page.locator('[data-detail="scenarios"]').click()
    assert_no_overflow(page, width, "scenario cards")
    page.locator('[data-scenario-detail="voc"]').click()
    assert_no_overflow(page, width, "scenario table")
    page.locator('[data-evidence-view="cards"]').click()
    assert_no_overflow(page, width, "scenario evidence cards")
    page.locator('#primary-nav [data-view="nps-analysis"]').click()
    assert page.locator(".record-table").count() > 0
    assert page.locator(".record-table td .record-label").first.is_visible() == (width <= 780)
    assert page.locator(".record-table td").first.evaluate("e=>getComputedStyle(e).display") == (
        "block" if width <= 780 else "table-cell"
    )
    assert LONG_TEXT in page.locator(".record-table").inner_text()
    panel = page.locator("#screen-filters")
    chips = panel.locator(".filter-chips")

    def select_app():
        panel.get_by_role("button", name="Filtros", exact=True).click()
        page.get_by_role("button", name="Canal: Web", exact=True).click()
        page.get_by_role("option", name="App", exact=True).click()

    select_app()
    assert "Canal: Web" in chips.inner_text()
    page.get_by_role("button", name="Cerrar panel").click()
    assert "Canal: Web" in chips.inner_text()
    select_app()
    page.get_by_role("button", name="Aplicar filtros").click()
    assert "Canal: App" in chips.inner_text()
    assert page.locator("#content .error").count() == 0
    panel.get_by_role("button", name="Quitar filtro Canal").click()
    assert "Canal: Todos" in chips.inner_text()
    assert_no_overflow(page, width, "comments filters")
    print(
        f"PASS reader {width}px: three routes, draft/cancel/apply/remove, no overflow", flush=True
    )


def check_admin(page, index, width):
    page.set_viewport_size({"width": width, "height": 900})
    load(page, index, "/admin")
    page.locator("#admin-nav").click()
    routes = ("health", "usage", "usage-analysis", "subscribers", "business", "logs")
    assert page.locator('#publication-form').count() == int(width > 780)
    for route in routes:
        page.locator(f'#secondary-nav [data-admin-route="{route}"]').click()
        page.locator(f'#secondary-nav [data-admin-route="{route}"][aria-pressed="true"]').wait_for()
        assert_no_overflow(page, width, route)
        assert (
            not page.locator("#content").inner_text().startswith("No se ha podido abrir la edición")
        )
    if width <= 780:
        load(page, index, "/admin#admin/import/evolution")
        assert page.locator('#publication-form').count() == 0
        assert page.locator('[data-admin-route="health"][aria-pressed="true"]').count() == 1
    print(f"PASS admin {width}px: {len(routes)} admin routes and viewport overflow", flush=True)


def check_charts(page, index):
    page.set_viewport_size({"width": 390, "height": 900})
    load(page, index, "/reader")
    for section, view, expected in (
        ("summary", "period-aggregates", 1),
        ("summary", "daily", 2),
        ("summary", "cohorts", 1),
        ("nps-analysis", "topics", 1),
        ("linking", "entity-summary", 1),
    ):
        page.locator(f'[data-view="{section}"]').click()
        page.locator(f'[data-detail="{view}"]').click()
        page.wait_for_function(
            "n=>document.querySelectorAll('.plotly-graph').length===n && [...document.querySelectorAll('.plotly-graph')].every(e=>e._fullLayout && e._fullLayout._size.w>=40)",
            arg=expected,
            timeout=10000,
        )
        for width in (390, 320, 1024, 390):
            page.set_viewport_size({"width": width, "height": 900})
            page.wait_for_function(
                """() => [...document.querySelectorAll('.chart')].every(e => {
                    const graph = e.querySelector('.plotly-graph');
                    return graph?._fullLayout &&
                        Math.abs(graph._fullLayout.width - e.clientWidth) <= 1 &&
                        graph._fullLayout._size.w >= 40;
                })""",
                timeout=10000,
            )
            assert_no_overflow(page, width, view)
        print(f"PASS Plotly {view}: real chart resize 390/320/1024/390px", flush=True)


def main():
    plotly_js = os.environ.get("PLOTLY_JS")
    index = template()
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(
            executable_path=os.environ.get("CHROMIUM_PATH") or shutil.which("chromium"),
            args=["--no-sandbox"],
        )
        try:
            page = browser.new_page()
            errors = []
            page.on("pageerror", lambda error: errors.append(str(error)))
            page.set_default_timeout(4000)
            # Block external requests; the optional real chart test serves a local bundle.
            page.route("**/*", lambda route: route.abort())
            for width in (1440, 1024, 768, 390, 320):
                check_reader(page, index, width)
            for width in (1440, 390, 320):
                check_admin(page, index, width)
            # A resize from desktop ingestion to mobile must leave ingestion immediately.
            page.set_viewport_size({"width": 1440, "height": 900})
            load(page, index, "/admin#admin/import/evolution")
            assert page.locator('[data-admin-route="health"][aria-pressed="true"]').count() == 1
            assert page.locator('#publication-form').count() == 1
            page.set_viewport_size({"width": 390, "height": 900})
            page.wait_for_selector('#publication-form', state='detached')
            assert page.locator('[data-admin-route="health"][aria-pressed="true"]').count() == 1
            load(page, index, "/hidden#insights/summary/period-aggregates")
            assert page.locator('[data-view="summary"]').count() == 0
            assert page.locator("#screen-title").inner_text() == "Comentarios"
            load(page, index, "/reader#admin/settings/evolution")
            assert page.locator("#admin-nav").count() == 0
            assert page.locator("#secondary-nav").is_hidden()
            if plotly_js:
                page.route(
                    "https://cdn.plot.ly/**",
                    lambda route: route.fulfill(
                        path=plotly_js, content_type="application/javascript"
                    ),
                )
                check_charts(page, template(plotly=True))
            assert not errors, errors
            print(
                "PASS hidden evolution and reader direct admin hash; no JS exceptions", flush=True
            )
        finally:
            browser.close()


if __name__ == "__main__":
    main()
