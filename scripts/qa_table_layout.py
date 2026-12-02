"""Browser regression checks for the shared table layout, using synthetic data only.

Run: python scripts/qa_table_layout.py (requires Playwright/Chromium, like
qa_webapp_responsive.py). No remote requests or real customer records.
"""

import json
import os
import shutil
from copy import deepcopy

from playwright.sync_api import sync_playwright
from qa_webapp_responsive import FIXTURE, LONG_TEXT, assert_no_overflow, result, template

INCIDENT_ID = "INC000100000001"
EMAIL = "usuario.sintetico.con.nombre.muy.largo@example.invalid"
STAMP = "2026-11-30T12:00:00Z"


def fixture():
    publication = deepcopy(FIXTURE)
    comments = publication["screens"]["comments"]
    topic = comments["topics"]["Web"]["Detractores"]
    topic["scope"]["count_label"] = "Comentarios · detractores"
    topic["rows"] = [
        {"n": 64, "top_terms": ["Continuidad y rendimiento"], "examples": [LONG_TEXT * 3]},
    ]
    evidence = publication["screens"]["linking"]["situation"]["evidence"]
    evidence["columns"] = [
        "NPS Topic",
        "Incident ID",
        "Incident Summary",
        "Detractor Comment",
        "Confianza semántica",
    ]
    evidence["rows"] = [
        {
            "NPS Topic": "Acceso y autenticación > Validación de dispositivo fallida",
            "Incident ID": INCIDENT_ID,
            "Incident ID__href": "https://example.invalid/incident/" + INCIDENT_ID,
            "Incident Summary": LONG_TEXT * 3,
            "Detractor Comment": "Texto sintético de prueba sin datos de clientes.",
            "Confianza semántica": "n/d",
        }
    ]
    return publication


def admin_responses():
    user = {
        "email": EMAIL,
        "activeDays": 7,
        "sessions": 126,
        "views": 400,
        "errors": 3,
        "lastSeenAt": STAMP,
        "firstSeenAt": "2026-11-01T10:00:00Z",
        "recentSessions": 12,
        "recentEvents": 32,
        "events": 120,
    }
    return {
        "getAdminConsole": {
            "version": "qa",
            "contract": "5.1",
            "publications": 1,
            "audiences": 1,
            "reports": 1,
            "access": {"ready": True},
            "latest": [
                {
                    "owner": "BBVA España",
                    "period": "Noviembre 2026",
                    "generatedAt": STAMP,
                    "importedAt": STAMP,
                    "method": "Journeys rotos",
                }
            ],
        },
        "getUsageAnalytics": {
            "generatedAt": STAMP,
            "kpis": {},
            "weekOverWeek": {},
            "tracking": {"rowsAnalyzed": 120},
            "adoptionUsers": [user],
            "mostActive": [user],
            "leastActive": [user],
            "dailyTrend": [],
            "adoptionTrend": [],
        },
        "getNewsletterAudit": {
            "ready": True,
            "rows": [
                {
                    "at": STAMP,
                    "user": EMAIL,
                    "mode": "test",
                    "owner": "BBVA España",
                    "requested": 120,
                    "accepted": 119,
                    "status": "PARTIAL",
                }
            ],
        },
        "getNewsletterWorkspace": {
            "scope": {"scopeKey": "qa", "ownerSupportCompany": "BBVA España"},
            "subject": "QA",
            "recipients": [{"email": EMAIL, "active": True}],
            "activeCount": 1,
            "sender": {"ready": True, "name": "QA", "effective": "qa@example.invalid"},
        },
        "getActivityReport": {
            "generatedAt": STAMP,
            "summary": {
                "performanceVersion": "qa",
                "performanceEvents": 20,
                "historicalEvents": 5,
                "errors": 2,
                "serverP95Ms": 12,
                "renderP95Ms": 34,
            },
            "slowCalls": [{"operation": "getPublishedShell", "durationMs": 125}],
            "screens": [{"view": "Comentarios", "count": 30}],
            "actions": [{"action": "Filtros", "count": 12}],
            "events": [
                {
                    "timestamp": STAMP,
                    "user": EMAIL,
                    "action": "getPublishedShell",
                    "durationMs": 125,
                }
            ],
        },
        "getEvolutionNpsSettings": {"visible": True},
        "getPublicationSettings": {"id": "qa", "url": ""},
    }


def open_app(page, *, admin=False, report_url=""):
    page.goto("about:blank")
    viewer = {
        "isAdmin": admin,
        "local": not admin,
        "evolutionNpsVisible": True,
        "scopeKey": "qa",
        "reportUrl": report_url,
        "publicationCatalog": [],
        "adminContext": "qa",
        "selectedScopeKey": "qa",
        "newsletterCatalog": [{"scopeKey": "qa", "label": "QA"}],
    }
    html = result(template(), fixture(), viewer)
    if admin:
        # Stub the authenticated RPC boundary, not the production renderer.
        responses = json.dumps(admin_responses(), ensure_ascii=False)
        script = """<script>window.google={script:{run:{withSuccessHandler(success){
          return {withFailureHandler(failure){return new Proxy({}, {get:(_,name)=>(...args)=>{
            queueMicrotask(()=>success(RESPONSES[name]||{}));
          }});}};
        }}}};</script>""".replace(
            "RESPONSES", "(" + responses + ")"
        )
        html = html.replace("<script>\n(async () => {", script + "\n<script>\n(async () => {", 1)
    page.set_content(html, wait_until="domcontentloaded")
    page.wait_for_selector("#primary-nav button", state="visible")


REPORT_URL = "https://docs.google.com/presentation/d/qa_report/edit"


def check_report_navigation(page, width):
    page.set_viewport_size({"width": width, "height": 900})
    open_app(page, admin=True, report_url=REPORT_URL)
    report = page.locator("#report-link")
    admin = page.locator("#admin-nav")
    assert report.is_visible()
    assert report.inner_text() == "Informes"
    assert report.get_attribute("href") == REPORT_URL
    assert report.get_attribute("target") == "_blank"
    assert report.get_attribute("rel") == "noopener noreferrer"
    assert report.evaluate("e=>e.nextElementSibling.id==='admin-nav'")
    assert admin.evaluate("e=>parseFloat(getComputedStyle(e).marginInlineStart)") == 0
    assert report.evaluate("e=>e.getBoundingClientRect().height>=44")
    if width > 780:
        nav_right = page.locator("#primary-nav").evaluate(
            "e=>e.getBoundingClientRect().right-parseFloat(getComputedStyle(e).paddingRight)"
        )
        assert abs(nav_right - admin.bounding_box()["x"] - admin.bounding_box()["width"]) <= 2
    admin.click()
    assert report.is_visible()
    assert report.get_attribute("href") == REPORT_URL
    assert page.locator("#screen-markets").is_hidden()
    assert page.locator("#screen-filters").is_hidden()
    assert_no_overflow(page, width, "admin reports navigation")
    open_app(page, admin=True)
    assert report.is_hidden()
    assert report.get_attribute("href") is None
    if width > 780:
        assert admin.evaluate("e=>parseFloat(getComputedStyle(e).marginInlineStart)") > 0
    open_app(page, report_url=REPORT_URL)
    assert report.is_visible()
    assert admin.count() == 0
    assert_no_overflow(page, width, "reader reports navigation")
    print(f"PASS report navigation {width}px", flush=True)


def check_table(table, width):
    table.wait_for(state="visible")
    font_size = table.locator("tbody td").first.evaluate(
        "e=>parseFloat(getComputedStyle(e).fontSize)",
    )
    assert font_size >= 15
    if width <= 780:
        assert table.locator("tbody td .record-label").first.is_visible()
        assert table.locator("tbody td").first.evaluate("e=>getComputedStyle(e).display") == "block"
        assert table.evaluate("e=>e.scrollWidth<=e.clientWidth+2")
    else:
        headers = table.locator("thead th").evaluate_all(
            """es=>es.map(e=>({
          width:e.getBoundingClientRect().width,height:e.getBoundingClientRect().height,
          kind:e.dataset.columnKind,text:e.innerText}))""",
        )
        assert min(header["width"] for header in headers) >= 111, headers
        assert max(header["height"] for header in headers) <= 120, headers
        assert table.evaluate("e=>getComputedStyle(e).tableLayout==='fixed'")


def check_reader(page, width):
    page.set_viewport_size({"width": width, "height": 900})
    open_app(page)
    page.locator('[data-view="nps-analysis"]').click()
    topics = page.locator(".record-table").first
    check_table(topics, width)
    assert "64" in topics.inner_text()
    assert LONG_TEXT in topics.inner_text()
    assert_no_overflow(page, width, "topic table")
    page.locator('[data-view="linking"]').click()
    evidence = page.locator(".record-table").filter(has_text=INCIDENT_ID).first
    check_table(evidence, width)
    link = evidence.get_by_role("link", name=INCIDENT_ID)
    assert link.get_attribute("href") == "https://example.invalid/incident/" + INCIDENT_ID
    if width > 780:
        assert link.evaluate("e=>e.getClientRects().length") == 1, "Helix identifier wrapped"
        widths = evidence.locator("thead th").evaluate_all("es=>es.map(e=>e.offsetWidth)")
        assert abs(widths[2] - widths[3]) <= 1, widths
        assert widths[1] >= 191 and widths[4] >= 111, widths
    assert_no_overflow(page, width, "evidence table")
    print(f"PASS reader {width}px: topic/evidence dimensions, link and full text", flush=True)


def check_admin(page, width):
    page.set_viewport_size({"width": width, "height": 900})
    open_app(page, admin=True)
    assert page.locator("#screen-markets").is_visible()
    page.locator("#admin-nav").click()
    assert page.locator("#screen-markets").is_hidden()
    assert page.locator("#screen-filters").is_hidden()
    for route, selector, count in (
        ("health", "#health-body .record-table", 1),
        ("usage", "#admin-adoption-rows .record-table", 1),
        ("usage-analysis", ".admin-table-wrap .record-table", 2),
        ("logs", "#log-history .record-table", 1),
    ):
        page.locator(f'[data-admin-route="{route}"]').click()
        assert page.locator("#screen-markets").is_hidden()
        assert page.locator("#screen-filters").is_hidden()
        tables = page.locator(selector)
        tables.first.wait_for(state="visible")
        assert tables.count() == count
        for table in tables.all():
            check_table(table, width)
        if route == "usage-analysis":
            assert "3 incidencias" in tables.first.inner_text()
        assert_no_overflow(page, width, route)
    page.locator("#admin-log-section").select_option("telemetry")
    tables = page.locator("#activity-body .record-table")
    tables.first.wait_for(state="visible")
    assert tables.count() == 4
    for table in tables.all():
        check_table(table, width)
    assert_no_overflow(page, width, "telemetry")
    page.locator('[data-admin-route="subscribers"]').click()
    page.locator(".recipient-row").first.wait_for(state="visible")
    assert EMAIL in page.locator(".recipient-row").first.inner_text()
    assert_no_overflow(page, width, "subscribers")
    page.locator('[data-view="nps-analysis"]').click()
    assert page.locator("#screen-markets").is_visible()
    assert page.locator("#screen-filters").is_visible()
    print(
        f"PASS admin {width}px: publications, adoption, users, logs, telemetry and subscriptions",
        flush=True,
    )


def main():
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(
            executable_path=os.environ.get("CHROMIUM_PATH") or shutil.which("chromium"),
            args=["--no-sandbox"],
        )
        try:
            page = browser.new_page()
            page.set_default_timeout(5000)
            errors = []
            page.on("pageerror", lambda error: errors.append(str(error)))
            page.route("**/*", lambda route: route.abort())
            for width in (1440, 1280, 1024, 768, 390, 320):
                check_reader(page, width)
            for width in (1440, 1024, 390, 320):
                check_admin(page, width)
            for width in (1440, 390, 320):
                check_report_navigation(page, width)
            assert not errors, errors
        finally:
            browser.close()


if __name__ == "__main__":
    main()
