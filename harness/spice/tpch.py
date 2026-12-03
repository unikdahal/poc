"""The same 22 TPC-H-derived queries the Spark/Sail POC uses, run over Flight SQL against Spice.

Tables are Spice datasets named after the TPC-H tables, so the query text is unchanged. Query 15
uses a temporary view; if Spice refuses it, the CTE form of the same query is run and the fallback
is recorded.
"""

from __future__ import annotations

import re
import time
from pathlib import Path

from harness import tpch as base
from harness.spice.spice import Flight, arrow_rows, err

CTE = Path(__file__).resolve().parent.parent / "queries" / "tpch_cte"
_FALLBACK: dict[int, str] = {}


def _stmts(path: Path) -> list[str]:
    text = "\n".join(l for l in path.read_text().splitlines() if not l.strip().startswith("--"))
    return [s.strip() for s in text.split(";") if s.strip()]


def run(f: Flight, q: int):
    """Returns (rows, columns, seconds, variant). Seconds = plan + execute + full fetch at the client."""
    variants = [("as-is", base.statements(q))]
    if (CTE / f"q{q}.sql").exists():
        variants.append(("cte", _stmts(CTE / f"q{q}.sql")))
    if _FALLBACK.get(q):
        variants = [v for v in variants if v[0] == _FALLBACK[q]]
    last = None
    for name, stmts in variants:
        rows = cols = None
        t0 = time.perf_counter()
        try:
            for s in stmts:
                tbl = f.table(s)
                if re.match(r"(?is)^\s*(select|with)\b", s):
                    rows, cols = arrow_rows(tbl), tbl.column_names
            secs = time.perf_counter() - t0
            if name != "as-is":
                _FALLBACK[q] = name
            return rows, cols, secs, name
        except Exception as e:  # noqa: BLE001
            last = e
            if name == "as-is" and len(variants) > 1:
                _FALLBACK.setdefault(f"q{q}_as_is_error", err(e))  # type: ignore[index]
                # drop any half-created view
                try:
                    f.table("DROP VIEW IF EXISTS revenue0")
                except Exception:  # noqa: BLE001
                    pass
                continue
            raise
    raise last  # type: ignore[misc]


def fallbacks() -> dict:
    return {str(k): v for k, v in _FALLBACK.items()}
