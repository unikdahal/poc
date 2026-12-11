import { useEffect, useMemo, useRef, useState } from "react";

/** A time range in epoch ms; `null` ends are open. */
export interface Range {
  from: number | null;
  to: number | null;
}

const DAY = 86_400_000;
const startOfDay = (t: number) => {
  const d = new Date(t);
  d.setHours(0, 0, 0, 0);
  return d.getTime();
};
const addDays = (t: number, n: number) => {
  const d = new Date(t);
  d.setDate(d.getDate() + n);
  return d.getTime();
};
const fmtDay = (t: number, year = false) =>
  new Date(t).toLocaleDateString(undefined, { month: "short", day: "numeric", ...(year ? { year: "numeric" } : {}) });

const PRESETS: { label: string; range: () => Range }[] = [
  { label: "Today", range: () => ({ from: startOfDay(Date.now()), to: null }) },
  { label: "Yesterday", range: () => ({ from: addDays(startOfDay(Date.now()), -1), to: startOfDay(Date.now()) }) },
  { label: "Last 24 hours", range: () => ({ from: Date.now() - DAY, to: null }) },
  { label: "Last 7 days", range: () => ({ from: addDays(startOfDay(Date.now()), -6), to: null }) },
  { label: "Last 10 days", range: () => ({ from: addDays(startOfDay(Date.now()), -9), to: null }) },
  { label: "Any time", range: () => ({ from: null, to: null }) },
];

/** What the button says for a range. */
export function rangeLabel(r: Range): string {
  if (r.from == null && r.to == null) return "Any time";
  for (const p of PRESETS) {
    const x = p.range();
    // presets that end "now" match on their start day
    if (x.to == null && r.to == null && x.from != null && r.from != null && Math.abs(x.from - r.from) < 60_000) return p.label;
    if (x.from === r.from && x.to === r.to) return p.label;
  }
  const thisYear = new Date().getFullYear();
  const yr = (t: number) => new Date(t).getFullYear() !== thisYear;
  if (r.from != null && r.to != null) {
    const last = r.to - 1;
    if (startOfDay(r.from) === startOfDay(last)) return fmtDay(r.from, yr(r.from));
    return `${fmtDay(r.from, yr(r.from))} – ${fmtDay(last, yr(last))}`;
  }
  return r.from != null ? `Since ${fmtDay(r.from, yr(r.from))}` : `Before ${fmtDay(r.to!, yr(r.to!))}`;
}

/**
 * The runs list's date filter: presets, or a range picked on a month
 * calendar (click a first and a last day; one click and Enter picks a day).
 * `marks` are days that have runs, shown with a dot.
 */
export function DateRangePicker({ value, onChange, marks }: { value: Range; onChange: (r: Range) => void; marks?: Set<number> }) {
  const [open, setOpen] = useState(false);
  const [month, setMonth] = useState(() => {
    const d = new Date(value.from ?? Date.now());
    return new Date(d.getFullYear(), d.getMonth(), 1).getTime();
  });
  const [first, setFirst] = useState<number | null>(null);
  const [hover, setHover] = useState<number | null>(null);
  const box = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (!open) return;
    const close = (e: MouseEvent) => box.current && !box.current.contains(e.target as Node) && setOpen(false);
    const esc = (e: KeyboardEvent) => e.key === "Escape" && setOpen(false);
    document.addEventListener("mousedown", close);
    document.addEventListener("keydown", esc);
    return () => {
      document.removeEventListener("mousedown", close);
      document.removeEventListener("keydown", esc);
    };
  }, [open]);

  const days = useMemo(() => {
    const m = new Date(month);
    const lead = (m.getDay() + 6) % 7; // weeks start on Monday
    const start = addDays(month, -lead);
    return Array.from({ length: 42 }, (_, i) => addDays(start, i));
  }, [month]);

  const pick = (d: number) => {
    if (first == null) {
      setFirst(d);
      return;
    }
    const [a, b] = d < first ? [d, first] : [first, d];
    onChange({ from: a, to: addDays(b, 1) });
    setFirst(null);
    setOpen(false);
  };

  // the highlighted span: the range being picked, else the current value
  const lo = first != null ? Math.min(first, hover ?? first) : value.from != null ? startOfDay(value.from) : null;
  const hi = first != null ? Math.max(first, hover ?? first) : value.to != null ? startOfDay(value.to - 1) : value.from != null ? startOfDay(Date.now()) : null;
  const today = startOfDay(Date.now());
  const monthIdx = new Date(month).getMonth();
  const active = value.from != null || value.to != null;

  return (
    <div className="relative" ref={box}>
      <button
        onClick={() => setOpen((o) => !o)}
        aria-haspopup="dialog"
        aria-expanded={open}
        className={`h-[34px] flex items-center gap-2 border rounded-md px-3 ${active ? "border-cool text-ink bg-[var(--color-tint-cool)]" : "border-steel-3 bg-steel-1"}`}
      >
        <svg width="15" height="15" viewBox="0 0 16 16" aria-hidden fill="none" stroke="currentColor" strokeWidth="1.4">
          <rect x="2" y="3" width="12" height="11" rx="1.5" />
          <path d="M2 6.5h12M5.5 1.8v2.6M10.5 1.8v2.6" strokeLinecap="round" />
        </svg>
        <span className="num">{rangeLabel(value)}</span>
      </button>
      {open && (
        <div role="dialog" aria-label="Choose dates" className="absolute right-0 mt-2 z-40 flex bg-steel-0 border border-steel-2 rounded-lg shadow-[0_12px_32px_rgba(0,0,0,0.18)]">
          <ul className="py-2 border-r border-steel-2 w-40">
            {PRESETS.map((p) => (
              <li key={p.label}>
                <button
                  onClick={() => {
                    onChange(p.range());
                    setFirst(null);
                    setOpen(false);
                  }}
                  className={`w-full text-left px-4 py-1.5 text-[13.5px] hover:bg-steel-1 ${rangeLabel(value) === p.label ? "text-cool font-medium" : ""}`}
                >
                  {p.label}
                </button>
              </li>
            ))}
          </ul>
          <div className="p-3 w-[300px]">
            <div className="flex items-center justify-between mb-2">
              <button aria-label="Previous month" className="w-7 h-7 rounded hover:bg-steel-1" onClick={() => setMonth(new Date(new Date(month).setMonth(monthIdx - 1)).getTime())}>
                ‹
              </button>
              <span className="font-medium">{new Date(month).toLocaleDateString(undefined, { month: "long", year: "numeric" })}</span>
              <button aria-label="Next month" className="w-7 h-7 rounded hover:bg-steel-1" onClick={() => setMonth(new Date(new Date(month).setMonth(monthIdx + 1)).getTime())}>
                ›
              </button>
            </div>
            <div className="grid grid-cols-7 text-center text-[11.5px] text-mist mb-1">
              {["Mo", "Tu", "We", "Th", "Fr", "Sa", "Su"].map((d) => (
                <span key={d}>{d}</span>
              ))}
            </div>
            <div className="grid grid-cols-7 gap-y-0.5" onMouseLeave={() => setHover(null)}>
              {days.map((d) => {
                const inMonth = new Date(d).getMonth() === monthIdx;
                const inRange = lo != null && hi != null && d >= lo && d <= hi;
                const edge = d === lo || d === hi;
                const future = d > today;
                return (
                  <button
                    key={d}
                    disabled={future}
                    onClick={() => pick(d)}
                    onMouseEnter={() => setHover(d)}
                    aria-label={new Date(d).toDateString()}
                    aria-pressed={inRange}
                    className={`relative h-9 text-[13px] num rounded-md disabled:opacity-30 ${
                      edge ? "bg-cool text-steel-0 font-medium" : inRange ? "bg-[var(--color-tint-cool)]" : "hover:bg-steel-1"
                    } ${inMonth ? "" : "text-mist/60"} ${d === today && !edge ? "ring-1 ring-inset ring-steel-3" : ""}`}
                  >
                    {new Date(d).getDate()}
                    {marks?.has(d) && <span aria-hidden className={`absolute left-1/2 -translate-x-1/2 bottom-1 w-1 h-1 rounded-full ${edge ? "bg-steel-0" : "bg-heat-3"}`} />}
                  </button>
                );
              })}
            </div>
            <p className="text-[12px] text-mist mt-2 h-4">{first != null ? "Now pick the last day (or the same day again)." : "Pick a first and a last day."}</p>
          </div>
        </div>
      )}
    </div>
  );
}

/** The range as it reads after a count: "in the last 7 days", "on Dec 7". */
export function rangePhrase(r: Range): string {
  const l = rangeLabel(r);
  if (l === "Any time") return "";
  if (l === "Today" || l === "Yesterday") return l.toLowerCase();
  if (l.startsWith("Last ")) return "in the " + l.toLowerCase();
  if (l.startsWith("Since ") || l.startsWith("Before ")) return l[0].toLowerCase() + l.slice(1);
  return l.includes("–") ? `from ${l}` : `on ${l}`;
}

/** Midnight (local) of the day a timestamp falls on. */
export const dayOf = startOfDay;
