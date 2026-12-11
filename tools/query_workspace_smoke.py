"""Exercise the production UI with a large, deterministic statement response."""
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from playwright.sync_api import sync_playwright

DIST = Path(__file__).resolve().parents[1] / "ui" / "dist"
PREFIX = "/spark/history"
SQL = [
    "SELECT region, SUM(amount) FROM sales.orders GROUP BY region",
    "INSERT INTO analytics.events SELECT * FROM raw.clickstream",
    "SELECT count(*) FROM warehouse.lineitem WHERE quantity > 10",
    "MERGE INTO dim.customers USING staging.updates ON id = user_id",
]


def row(i, now):
    return dict(
        key=f"statement-{i}", appId=f"application_1700012345_00{i % 8}", attemptId=None,
        submitted=now - i * 3000, durationMs=1000 + i * 83, state="FAILED" if i % 7 == 2 else "FINISHED",
        sqlHead=SQL[i % len(SQL)], user=["ada", "etl", "paul"][i % 3], tasks=i * 10, failedTasks=0,
        inputBytes=12345678 * i, inputRecords=i, spillBytes=0, cpuTimeMs=i, shuffleReadBytes=0,
        costUsd=0, tablesRead=[], tablesWritten=[], fingerprint="ab12",
    )


def serve(route):
    url = urlparse(route.request.url)
    path = url.path.removeprefix(PREFIX)
    if path == "/":
        html = (DIST / "index.html").read_text().replace("<head>", f'<head><script>window.__EMBER_BASE__="{PREFIX}"</script>')
        route.fulfill(content_type="text/html", body=html.replace('"/assets/', f'"{PREFIX}/assets/'))
    elif path.startswith("/assets/"):
        route.fulfill(path=DIST / path[1:])
    elif path == "/v2/status":
        route.fulfill(json=dict(indexedApplications=81, liveTails=2, rssBytes=158000000))
    elif path == "/v2/queries":
        q = parse_qs(url.query)
        now = int(q["to"][0])
        limit = int(q["limit"][0])
        ok = [30 + (i * 71 % 51) for i in range(96)]
        failed = [3 if i % 5 == 0 else 0 for i in range(96)]
        route.fulfill(json={
            "from": int(q["from"][0]), "to": now, "elapsedMs": 6, "matched": 5000,
            "hits": [row(i, now) for i in range(limit)],
            "facets": {"engines": [], "states": [["FAILED", 714], ["FINISHED", 4286]], "users": []},
            "histogram": {"binMs": int(q["binMs"][0]), "ok": ok, "failed": failed},
        })
    elif path.startswith("/v2/queries/"):
        i = int(path.split("-")[-1])
        detail = row(i, 1790000000000)
        detail.update(sql=SQL[i % len(SQL)], shuffleWriteBytes=0, comet=dict(
            executionId=i, detected=True, explainFallbackEnabled=True,
            summary=dict(nativeOps=1 + i, jvmOps=3 - i, totalOps=4, transitionOps=1,
                         nativeOpPct=25 * (1 + i), nativeTimePct=None),
            jvmOperators=[dict(operator="Project", count=3 - i, timeMs=322)],
            reasons=[dict(reason="Unsupported expression", category="Expression", operators=["Project"])] if i else [],
        ))
        route.fulfill(json=detail)
    else:
        route.fulfill(json=[])


with sync_playwright() as playwright:
    browser = playwright.chromium.launch()
    page = browser.new_page(viewport={"width": 1440, "height": 900})
    errors = []
    searches = []
    details = []
    requests = []

    def track(request):
        url = urlparse(request.url)
        if "/v2/" in url.path:
            requests.append(url.path)
        if url.path == PREFIX + "/v2/queries":
            searches.append(parse_qs(url.query))
        elif url.path.startswith(PREFIX + "/v2/queries/"):
            details.append(url.path)

    page.on("request", track)
    page.on("pageerror", lambda exc: errors.append(str(exc)))
    page.route("**/*", serve)
    page.goto(f"https://ember.test{PREFIX}/")
    page.get_by_label("Result limit").select_option("5000")
    page.locator('table[aria-rowcount="5001"]').wait_for()
    page.get_by_label("Result limit").blur()
    assert page.locator("tbody tr[aria-selected]").count() < 50
    page.evaluate("document.fonts.ready")
    page.screenshot(path="workspace.png")
    page.keyboard.press("j")
    page.keyboard.press("j")
    page.keyboard.press("j")
    page.get_by_label("Selected statement").wait_for()
    page.get_by_role("button", name="Copy SQL", exact=True).wait_for()
    assert len(details) == 1 and details[0].endswith("/statement-2"), details
    page.keyboard.press("Escape")
    page.get_by_label("Selected statement").wait_for(state="hidden")
    page.get_by_label("Compact rows").click()
    page.locator(".result-scroll").evaluate("e => e.scrollTop = e.scrollHeight")
    page.locator('tr[aria-rowindex="5001"]').wait_for()
    page.keyboard.press("/")
    searches.clear()
    page.keyboard.type("orders", delay=85)
    assert page.get_by_label("Search SQL text").input_value() == "orders"
    assert not searches, searches
    page.wait_for_timeout(700)
    assert not searches, searches
    page.wait_for_url("**/*q=orders*")
    page.locator('[aria-label="Query results"][aria-busy="false"]').wait_for()
    assert [q.get("q") for q in searches] == [["orders"]], searches
    assert urlparse(page.url).path == PREFIX + "/"
    page.get_by_label("Search SQL text").fill("uncommitted")
    page.get_by_role("button", name="Clear filters").click()
    page.wait_for_url("**/?win=21600000")
    page.get_by_label("Search SQL text").fill("sales")
    page.keyboard.press("Enter")
    page.wait_for_url("**/*q=sales*")
    page.wait_for_timeout(1400)
    assert [q.get("q") for q in searches] == [["orders"], None, ["sales"]], searches
    page.set_viewport_size({"width": 390, "height": 844})
    page.screenshot(path="mobile.png", full_page=True)
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    assert page.locator(".sql-preview").first.evaluate("e => e.clientWidth > 130")
    page.set_viewport_size({"width": 1440, "height": 900})
    requests.clear()
    page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
    page.wait_for_timeout(5400)
    assert not requests, requests
    page.get_by_label("Refresh queries").click()
    page.locator('[aria-label="Query results"][aria-busy="false"]').wait_for()
    assert requests == [PREFIX + "/v2/queries"], requests
    details.clear()
    page.locator(".compare-pick").nth(0).check()
    page.locator(".compare-pick").nth(1).check()
    page.get_by_role("link", name="Compare SQL →").click()
    page.get_by_text("+25.0 pp", exact=True).wait_for()
    page.get_by_text("New · Expression").wait_for()
    assert len(details) == 2, details
    page.get_by_role("button", name="Swap").click()
    page.get_by_text("-25.0 pp", exact=True).wait_for()
    page.get_by_text("Only in baseline · Expression").wait_for()
    assert len(details) == 2, details
    page.locator('a[href$="/engines"]').first.click()
    page.locator("#q").wait_for()
    page.wait_for_timeout(600)
    requests.clear()
    page.evaluate("document.dispatchEvent(new Event('visibilitychange'))")
    page.wait_for_timeout(10500)
    assert not requests, requests
    assert not errors, errors
    browser.close()
