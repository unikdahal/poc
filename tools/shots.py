import asyncio, sys
from playwright.async_api import async_playwright
base = sys.argv[1]; out = sys.argv[2]; pages = sys.argv[3:]
async def main():
    async with async_playwright() as p:
        b = await p.chromium.launch(executable_path="/usr/bin/google-chrome", args=["--no-sandbox"])
        pg = await b.new_page(viewport={"width": 1400, "height": 1000})
        errors = []
        pg.on("pageerror", lambda e: errors.append(str(e)))
        pg.on("console", lambda m: errors.append(m.text) if m.type == "error" else None)
        for i, path in enumerate(pages):
            errors.clear()
            await pg.goto(base + path, wait_until="networkidle")
            await pg.wait_for_timeout(1200)
            # expand timelines / DAG if present
            for sel in [".expand-application-timeline", ".expand-dag-viz", ".expand-task-assignment-timeline"]:
                if await pg.query_selector(sel):
                    await pg.click(sel); await pg.wait_for_timeout(800)
            name = f"{out}/{i:02d}.png"
            await pg.screenshot(path=name, full_page=False)
            txt = (await pg.inner_text("body"))[:150].replace("\n", " | ")
            print(f"{path}\n   errors={errors[:3]}\n   text={txt}")
        await b.close()
asyncio.run(main())
