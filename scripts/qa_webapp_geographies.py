"""Synthetic Chromium tests of geographic scope, filters and publication isolation."""

import json
import os
import shutil

from playwright.sync_api import sync_playwright
from qa_webapp_responsive import assert_no_overflow, result, template


def payload(key, owner, month, channels):
    groups = ["Todos", "Detractores", "Promotores"]
    return {
        "generated_at": "2026-11-30T12:00:00Z",
        "scope": {"key": key, "owner_support_company": owner, "causal_method_label": "Journeys"},
        "filters": {"service_origin": owner, "year": "2026", "month": month},
        "screens": {
            "dashboard": {
                "context_label": owner,
                "metric_basis": "calendar_month_v1",
                "scope": {
                    "cumulative": {
                        "label": owner,
                        "note": "Racional " + owner,
                        "kpis": {"comments": 20},
                    },
                },
                "overview": {},
            },
            "comments": {
                "controls": {
                    "channels": channels,
                    "groups": groups,
                    "dimensions": ["Palanca"],
                    "defaults": {"channel": "Web", "group": "Detractores", "dimension": "Palanca"},
                },
                "topics": {
                    channel: {
                        group: {
                            "scope": {
                                "title": f"{owner} {channel} {group}",
                                "count_label": "Opiniones",
                            },
                            "rows": [
                                {
                                    "n": 3,
                                    "top_terms": ["Acceso"],
                                    "examples": [f"{owner} {channel} {group}"],
                                },
                            ],
                        }
                        for group in groups
                    }
                    for channel in channels
                },
            },
            "linking": {"available": False, "empty_state": owner},
            "data": {},
        },
    }


FIXTURES = {
    "mx": payload("mx", "BBVA México", "11", ["Todos", "Web", "App"]),
    "ar": payload("ar", "BBVA Argentina", "11", ["Todos", "Web", "App"]),
    "es": payload("es", "BBVA España", "10", ["Todos", "Web"]),
}
CATALOG = [
    {
        "scopeKey": key,
        "ownerSupportCompany": data["filters"]["service_origin"],
        "year": "2026",
        "month": data["filters"]["month"],
        "presentationUrl": "https://docs.google.com/presentation/d/STALE_" + key + "/edit",
    }
    for key, data in FIXTURES.items()
]


def build_html(index, locked=False):
    viewer = {
        "isAdmin": False,
        "local": False,
        "evolutionNpsVisible": True,
        "scopeKey": "mx",
        "reportUrl": "",
        "publicationCatalog": [] if locked else CATALOG,
        "causalMethodLocked": locked,
    }
    # Exercise the actual App RPC path with an in-memory Apps Script service double.
    stub = (
        "<script>window.DecompressionStream=undefined;const fixtures="
        + json.dumps(FIXTURES, ensure_ascii=False)
        + """;
window.__requests=[];
window.google={script:{run:{
  withSuccessHandler(cb){this.success=cb;return this},
  withFailureHandler(cb){this.failure=cb;return this},
  getPublishedShell(key){
    window.__requests.push(key);
    const cb=this.success,fail=this.failure;
    setTimeout(()=>{
      if(window.__failKey===key){fail(new Error('Error controlado'));return;}
      cb({payload:fixtures[key],evolutionNpsVisible:key!=="es",
          reportUrl:"https://docs.google.com/presentation/d/VERIFIED_"+key+"/edit"});
    },60);
  },
  recordActivityEvents(){this.success({accepted:1})}
},history:{replace(){}}}};
</script>"""
    )
    html = result(index, FIXTURES["mx"], viewer)
    entry = "<script>\n(async () => {"
    assert entry in html
    return html.replace(entry, stub + entry, 1)


def load(page, index, locked=False):
    page.goto("about:blank")
    page.set_content(build_html(index, locked), wait_until="domcontentloaded")
    page.wait_for_selector("#screen-markets button")


def check_geographies(page, index, width):
    page.set_viewport_size({"width": width, "height": 900})
    load(page, index)
    markets = page.locator("#screen-markets")
    assert markets.locator("button").all_text_contents() == ["Argentina", "España", "México"]
    assert markets.locator("img.radar-flag").count() == 3
    assert page.evaluate(
        'document.querySelector(".section-head").compareDocumentPosition('
        'document.querySelector("#screen-markets")) & Node.DOCUMENT_POSITION_FOLLOWING'
    )
    assert page.evaluate(
        'document.querySelector("#screen-markets").compareDocumentPosition('
        'document.querySelector("#content")) & Node.DOCUMENT_POSITION_FOLLOWING'
    )
    page.locator('#primary-nav [data-view="nps-analysis"]').click()
    panel = page.locator("#screen-filters")
    content = page.locator("#content")
    report = page.locator("#report-link")
    panel.get_by_role("button", name="Filtros", exact=True).click()
    page.get_by_role("button", name="Canal: Web", exact=True).click()
    page.get_by_role("option", name="App", exact=True).click()
    page.get_by_role("button", name="Grupo Score: Detractores", exact=True).click()
    page.get_by_role("option", name="Promotores", exact=True).click()
    page.get_by_role("button", name="Aplicar filtros").click()
    assert "Canal: App" in panel.inner_text()
    assert "Grupo Score: Promotores" in panel.inner_text()
    assert "BBVA México App Promotores" in content.inner_text()

    markets.get_by_role("button", name="Argentina", exact=True).click()
    page.locator('[data-market="BBVA Argentina"][aria-pressed="true"]').wait_for()
    assert "BBVA Argentina App Promotores" in content.inner_text()
    assert "BBVA México" not in content.inner_text()
    assert "Canal: App" in panel.inner_text()
    assert "Grupo Score: Promotores" in panel.inner_text()
    assert "Noviembre" in panel.inner_text()
    assert "VERIFIED_ar" in (report.get_attribute("href") or "")
    assert page.locator("#admin-nav").count() == 0

    # Failure restores the previous market rather than displaying mismatched data.
    page.evaluate("window.__failKey='es'")
    markets.get_by_role("button", name="España", exact=True).click()
    page.wait_for_selector("#content [role=alert]")
    assert markets.get_by_role("button", name="Argentina").get_attribute("aria-pressed") == "true"
    assert "BBVA Argentina App Promotores" in content.inner_text()
    page.evaluate("window.__failKey=''")

    markets.get_by_role("button", name="España", exact=True).click()
    page.locator('[data-market="BBVA España"][aria-pressed="true"]').wait_for()
    assert "Canal: Web" in panel.inner_text()
    assert "Grupo Score: Promotores" in panel.inner_text()
    assert "Octubre" in panel.inner_text()
    assert "BBVA España Web Promotores" in content.inner_text()
    assert page.locator("#primary-nav [data-view=summary]").count() == 0
    assert "VERIFIED_es" in (report.get_attribute("href") or "")
    assert_no_overflow(page, width, "geographies")
    assert page.evaluate("window.__requests") == ["ar", "es", "es"]
    print(
        f"PASS {width}px: flags, country scope, chips, channel reconciliation, "
        "error recovery, visibility/report isolation",
        flush=True,
    )


def main():
    index = template()
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(
            executable_path=os.environ.get("CHROMIUM_PATH") or shutil.which("chromium"),
            args=["--no-sandbox"],
        )
        try:
            page = browser.new_page()
            page.set_default_timeout(4000)
            errors = []
            page.on("pageerror", lambda error: errors.append(str(error)))
            page.route("**/*", lambda route: route.abort())
            for width in (1440, 390, 320):
                check_geographies(page, index, width)
            load(page, index, locked=True)
            assert page.locator("#screen-markets button").all_text_contents() == ["México"]
            assert page.evaluate("window.__requests") == []
            assert not errors, errors
            print("PASS newsletter locked to a single geography; no JS exceptions", flush=True)
        finally:
            browser.close()


if __name__ == "__main__":
    main()
