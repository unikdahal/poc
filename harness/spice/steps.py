"""Tiny helper so every check records a result (or its error) and the suite carries on."""

from __future__ import annotations

import time
import traceback

from harness.common import log, write_json
from harness.spice.spice import err


class Steps:
    def __init__(self, name: str):
        self.name = name
        self.res: dict = {}

    def run(self, key: str, fn, *a, **kw):
        t0 = time.time()
        log(f"--- {self.name}: {key}")
        try:
            r = fn(*a, **kw)
            if not isinstance(r, dict):
                r = {"value": r}
            r.setdefault("ok", True)
        except Exception as e:  # noqa: BLE001
            r = {"ok": False, "error": err(e), "trace": traceback.format_exc()[-1500:]}
        r["step_s"] = round(time.time() - t0, 2)
        self.res[key] = r
        log(f"    {key}: {summary(r)}")
        self.save()
        return r

    def save(self):
        write_json(self.name, self.res)


def summary(r: dict) -> str:
    s = {k: v for k, v in r.items() if k not in ("trace", "rows", "plan", "logs")}
    t = str(s)
    return t if len(t) < 600 else t[:600] + "..."
