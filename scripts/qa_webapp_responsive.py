"""Synthetic Chromium smoke checks; run after regenerating BrandIdentity.

Requires the Python Playwright package and a Chromium installation. No production
services or real customer records are used.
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
    "initiative": "bIA",
    "initiative_name": "Banca Inteligente y Autónoma",
    "initiative_credit": "Impulsado por",
}


def template():
    """Expand the actual Apps Script includes without contacting Google or Plotly."""
    index = (WEB / "Index.html").read_text(encoding="utf-8")
    index = re.sub(
        r"<\?!=\s*include\('([^']+)'\)\s*\?>",
        lambda match: (WEB / (match[1] + ".html")).read_text(encoding="utf-8"),
        index,
    )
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


FIXTURE = {
    "generated_at": "2026-11-30T12:00:00Z",
    "filters": {"service_origin": "BBVA España", "year": "2026", "month": "11"},
    "scope": {"key": "qa", "causal_method_label": "Journeys"},
    "screens": {
        "dashboard": {
            "context_label": "Noviembre 2026",
            "kpis": {"comments": 20, "classic_nps": 35},
            "overview": {},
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
                        "rows": [
                            {"n": 3, "top_terms": ["Acceso"], "examples": ["Ejemplo sintético"]},
                        ],
                        "insights": ["Racional de prueba"],
                    },
                },
            },
        },
        "linking": {
            "available": True,
            "situation": {
                "evidence": {"rows": [{"NPS Topic": "Acceso", "Comentario": "Ejemplo sintético"}]},
            },
            "scenarios": {
                "cards": [
                    {
                        "title": "Prueba de escenario",
                        "incident_records": [{"incident_id": "INC123", "summary": "Prueba"}],
                        "comment_records": [{"comment_id": "QA123", "comment": "Prueba"}],
                    },
                ],
            },
        },
        "data": {
            "nps": {"rows": [{"ID": "QA", "Comentario": "Texto de prueba"}]},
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
    for route in ("summary", "nps-analysis", "linking"):
        page.locator(f'#primary-nav [data-view="{route}"]').click()
        assert page.locator("#content .error").count() == 0, (
            route,
            page.locator("#content").inner_text()[:250],
        )
        assert_no_overflow(page, width, route)
    page.locator('#primary-nav [data-view="nps-analysis"]').click()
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
    for route in ("import", "data", "newsletter", "settings"):
        page.locator(f'#secondary-nav [data-admin-route="{route}"]').click()
        page.locator(f'#secondary-nav [data-admin-route="{route}"][aria-pressed="true"]').wait_for()
        assert_no_overflow(page, width, route)
        assert (
            not page.locator("#content").inner_text().startswith("No se ha podido abrir la edición")
        )
    print(f"PASS admin {width}px: four admin routes and viewport overflow", flush=True)


def main():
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
            # External navigation and charts are outside the synthetic test scope.
            page.route("**/*", lambda route: route.abort())
            for width in (1440, 1024, 768, 390, 320):
                check_reader(page, index, width)
            for width in (1440, 390, 320):
                check_admin(page, index, width)
            load(page, index, "/hidden#insights/summary/period-aggregates")
            assert page.locator('[data-view="summary"]').count() == 0
            assert page.locator("#screen-title").inner_text() == "Comentarios"
            load(page, index, "/reader#admin/settings/evolution")
            assert page.locator("#admin-nav").count() == 0
            assert page.locator("#secondary-nav").is_hidden()
            assert not errors, errors
            print(
                "PASS hidden evolution and reader direct admin hash; no JS exceptions", flush=True
            )
        finally:
            browser.close()


if __name__ == "__main__":
    main()
