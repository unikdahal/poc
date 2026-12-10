"""UI smoke test: starts the embedded binary on the diagnostic fixtures and
opens every view in headless Chromium, failing on console errors or missing
content. Screenshots go to the output directory.

Usage: python3 tools/ui_smoke.py <ember binary> [screenshot dir]
Needs: pip install playwright; a Chromium/Chrome (CHROME=/path/to/chrome).
"""
import asyncio
import os
import shutil
import subprocess
import sys
import tempfile
import json
import time
import urllib.parse
import urllib.request

from playwright.async_api import async_playwright

BIN = sys.argv[1]
SHOTS = sys.argv[2] if len(sys.argv) > 2 else None
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PORT = 18490
BASE = f"http://127.0.0.1:{PORT}"

# (name, path, text that must appear, optional click selector)
PAGES = [
    ("engines", "/engines", "fixture skew", None),
    ("diagnosis", "/history/app-fixture-skew/", "Skewed tasks in stage 0", None),
    ("timeline", "/history/app-fixture-skew/jobs/", "40 tasks on 2 executors", None),
    ("queries", "/history/app-fixture-join-smj/SQL/", "SortMergeJoin", None),
    ("stages", "/history/app-fixture-skew/stages/", "sorted by duration", "#stage-0\\.0"),
    ("executors", "/history/app-fixture-oom/executors/", "Container killed", None),
    ("cost", "/history/app-fixture-idle/cost/", "How this is estimated", None),
    ("pipelines", "/pipelines", "nightly orders join", None),
    ("tables", "/tables/spark_catalog.sales.orders", "app-fixture-join-smj", None),
    ("compare", "/compare?base=app-fixture-join-good&target=app-fixture-join-smj", "BroadcastHashJoin -> SortMergeJoin", None),
    ("query", "/query", "Run query", None),
    ("classic", "/classic/", "Spark", None),
]


def statement_pages():
    """Query history, a text search and a query profile, on the fixtures' own
    statements (found through the API, so the test follows the fixtures)."""
    get = lambda path: json.load(urllib.request.urlopen(BASE + path))
    t = min(a["attempts"][0]["startTimeEpoch"] for a in get("/api/v1/applications"))
    hits = get(f"/v2/queries?from={t - 3_600_000}&to={t + 20 * 3_600_000}&limit=50")["hits"]
    assert hits, "the fixtures have no SQL statements"
    s = max(hits, key=lambda h: len(h["executionIds"]))
    words = s["sqlHead"].split()
    needle = " ".join(words[: min(3, len(words))])
    ref = "/".join(urllib.parse.quote(x, safe="") for x in (s["appId"], s["attemptId"] or "_", s["key"]))
    return [
        ("history", f"/?day={s['submitted']}", "statements", None),
        ("search", f"/?day={s['submitted']}&q={urllib.parse.quote(needle)}", "match", None),
        ("profile", f"/queries/{ref}", "Where the time went", None),
    ]


async def run():
    work = tempfile.mkdtemp(prefix="ember-ui-")
    env = dict(os.environ, SPARK_HISTORY_OPTS=f"-Dspark.history.fs.logDirectory=file://{ROOT}/testdata/fixtures -Dspark.history.ui.port={PORT} -Dember.data.dir={work}")
    proc = subprocess.Popen([BIN], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    fails = []
    try:
        for _ in range(100):
            try:
                st = urllib.request.urlopen(BASE + "/v2/status").read()
                if b'"indexQueue":0' in st and b'"indexedApplications":8' in st:
                    break
            except Exception:
                pass
            time.sleep(0.2)
        PAGES.extend(statement_pages())
        async with async_playwright() as p:
            chrome = os.environ.get("CHROME") or shutil.which("google-chrome") or shutil.which("chromium")
            b = await p.chromium.launch(executable_path=chrome) if chrome else await p.chromium.launch()
            page = await b.new_page(viewport={"width": 1440, "height": 1000})
            errors = []
            page.on("console", lambda m: errors.append(m.text) if m.type == "error" else None)
            page.on("pageerror", lambda e: errors.append(str(e)))
            for name, path, text, click in PAGES:
                errors.clear()
                await page.goto(BASE + path)
                if click:
                    await page.wait_for_selector(click, timeout=10_000)
                    await page.click(click)
                try:
                    await page.get_by_text(text, exact=False).first.wait_for(timeout=10_000)
                    ok = True
                except Exception:
                    ok = False
                if name == "query":
                    await page.get_by_role("button", name="Run query").click()
                    try:
                        await page.get_by_text("rows", exact=False).first.wait_for(timeout=20_000)
                    except Exception:
                        ok = False
                if SHOTS:
                    os.makedirs(SHOTS, exist_ok=True)
                    await page.screenshot(path=os.path.join(SHOTS, f"{name}.png"), full_page=True)
                status = "ok" if ok and not errors else "FAIL"
                print(f"{status:4} {name:10} {path}" + (f"  errors: {errors[:2]}" if errors else "") + ("" if ok else f"  missing: {text!r}"))
                if status == "FAIL":
                    fails.append(name)
            await b.close()
    finally:
        proc.terminate()
        shutil.rmtree(work, ignore_errors=True)
    print("PASS" if not fails else f"FAIL: {fails}")
    return 1 if fails else 0


sys.exit(asyncio.run(run()))
