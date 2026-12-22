import { useEffect, useRef, useState } from "react";

export const MAX_WINDOW_MS = 24 * 60 * 60 * 1000; // strict 24h ceiling

export interface TimeWindow {
  from: number;
  to: number;
  /** When set, this is a rolling "Last X" window anchored to live `now`. */
  presetMs: number | null;
}

export const WINDOW_PRESETS: { label: string; ms: number }[] = [
  { label: "15m", ms: 15 * 60_000 },
  { label: "1h", ms: 60 * 60_000 },
  { label: "6h", ms: 6 * 60 * 60_000 },
  { label: "12h", ms: 12 * 60 * 60_000 },
  { label: "24h", ms: MAX_WINDOW_MS },
];

export function makePresetWindow(presetMs: number, anchor = Date.now()): TimeWindow {
  const span = Math.min(MAX_WINDOW_MS, Math.max(60_000, presetMs));
  return { from: anchor - span, to: anchor, presetMs: span };
}

export function clampWindow(from: number, to: number): { from: number; to: number; clamped: boolean } {
  let a = Math.min(from, to);
  let b = Math.max(from, to);
  if (b - a < 60_000) b = a + 60_000;
  if (b - a > MAX_WINDOW_MS) {
    a = b - MAX_WINDOW_MS;
    return { from: a, to: b, clamped: true };
  }
  return { from: a, to: b, clamped: false };
}

function toLocalInput(ts: number): string {
  const d = new Date(ts - new Date(ts).getTimezoneOffset() * 60_000);
  return d.toISOString().slice(0, 16);
}

function fromLocalInput(s: string): number | null {
  if (!s) return null;
  const t = Date.parse(s);
  return Number.isFinite(t) ? t : null;
}

export function formatWindowLabel(from: number, to: number): string {
  const a = new Date(from);
  const b = new Date(to);
  const sameDay = a.toDateString() === b.toDateString();
  const tFmt: Intl.DateTimeFormatOptions = { hour: "2-digit", minute: "2-digit", hour12: false };
  const dFmt: Intl.DateTimeFormatOptions = { month: "short", day: "numeric" };
  if (sameDay) {
    const isToday = a.toDateString() === new Date().toDateString();
    return `${isToday ? "Today" : a.toLocaleDateString(undefined, dFmt)} · ${a.toLocaleTimeString(undefined, tFmt)}–${b.toLocaleTimeString(undefined, tFmt)}`;
  }
  return `${a.toLocaleDateString(undefined, dFmt)} ${a.toLocaleTimeString(undefined, tFmt)} → ${b.toLocaleDateString(undefined, dFmt)} ${b.toLocaleTimeString(undefined, tFmt)}`;
}

/**
 * Datadog/Grafana-style sliding time range picker strictly capped at 24 hours.
 * Supports rolling presets (15m / 1h / 6h / 12h / 24h), stepping backward/forward
 * across midnight, and custom start/end slots clamped to <= 24h.
 */
export function TimeWindowPicker({
  value,
  onChange,
  anchorNow = Date.now(),
  allowFuture = false,
}: {
  value: TimeWindow;
  onChange: (next: TimeWindow) => void;
  anchorNow?: number;
  allowFuture?: boolean;
}) {
  const [open, setOpen] = useState(false);
  const [draftFrom, setDraftFrom] = useState(() => toLocalInput(value.from));
  const [draftTo, setDraftTo] = useState(() => toLocalInput(value.to));
  const [clampedNotice, setClampedNotice] = useState(false);
  const popRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (open) return;
    setDraftFrom(toLocalInput(value.from));
    setDraftTo(toLocalInput(value.to));
  }, [value.from, value.to, open]);

  useEffect(() => {
    if (!open) return;
    const onDown = (e: MouseEvent) => {
      if (popRef.current && !popRef.current.contains(e.target as Node)) setOpen(false);
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") setOpen(false);
    };
    window.addEventListener("mousedown", onDown);
    window.addEventListener("keydown", onKey);
    return () => {
      window.removeEventListener("mousedown", onDown);
      window.removeEventListener("keydown", onKey);
    };
  }, [open]);

  const span = Math.max(60_000, Math.min(MAX_WINDOW_MS, value.to - value.from));
  const canStepForward = allowFuture || value.to < anchorNow - 10_000;

  const step = (dir: -1 | 1) => {
    let nextTo = value.to + dir * span;
    if (!allowFuture && nextTo > anchorNow) nextTo = anchorNow;
    const nextFrom = nextTo - span;
    const isAtNow = !allowFuture && Math.abs(nextTo - anchorNow) < 15_000 && value.presetMs != null;
    onChange({
      from: nextFrom,
      to: nextTo,
      presetMs: isAtNow ? value.presetMs : null,
    });
  };

  const applyCustom = () => {
    const a = fromLocalInput(draftFrom);
    const b = fromLocalInput(draftTo);
    if (a == null || b == null) return;
    const res = clampWindow(a, b);
    setClampedNotice(res.clamped);
    onChange({ from: res.from, to: res.to, presetMs: null });
    if (!res.clamped) setOpen(false);
  };

  const spanHours = (value.to - value.from) / 3_600_000;
  const spanBadge =
    spanHours < 1 ? `${Math.max(1, Math.round((value.to - value.from) / 60_000))}m` : `${spanHours % 1 === 0 ? spanHours.toFixed(0) : spanHours.toFixed(1)}h`;

  return (
    <div className="relative inline-flex flex-wrap items-center gap-1.5" ref={popRef}>
      {/* Preset pills */}
      <div className="inline-flex items-center rounded-lg border border-steel-2 bg-steel-1 p-0.5 text-[11.5px]">
        {WINDOW_PRESETS.map((p) => {
          const active = value.presetMs === p.ms;
          return (
            <button
              key={p.label}
              type="button"
              onClick={() => {
                setClampedNotice(false);
                onChange(makePresetWindow(p.ms, anchorNow));
              }}
              className={`px-2 py-1 rounded-md transition-colors ${
                active ? "bg-steel-0 text-ink font-semibold shadow-xs" : "text-mist hover:text-ink"
              }`}
            >
              {p.label}
            </button>
          );
        })}
      </div>

      {/* Step & Custom Range trigger */}
      <div className="inline-flex items-center rounded-lg border border-steel-3 bg-steel-0 h-[32px] text-[12px]">
        <button
          type="button"
          onClick={() => step(-1)}
          className="px-2 h-full text-mist hover:text-ink hover:bg-steel-1 rounded-l-lg transition-colors"
          title={`Step back ${spanBadge}`}
          aria-label="Previous time window"
        >
          ‹
        </button>
        <button
          type="button"
          onClick={() => {
            setClampedNotice(false);
            setOpen((v) => !v);
          }}
          className="px-2.5 h-full flex items-center gap-1.5 hover:bg-steel-1 transition-colors num"
          title="Pick a custom time slot (max 24 hours)"
        >
          <span className="font-medium text-ink">{formatWindowLabel(value.from, value.to)}</span>
          <span className="px-1.5 py-0.2 rounded bg-steel-1 border border-steel-2 text-[10.5px] text-mist font-medium">
            {spanBadge}
          </span>
        </button>
        <button
          type="button"
          disabled={!canStepForward}
          onClick={() => step(1)}
          className="px-2 h-full text-mist hover:text-ink hover:bg-steel-1 rounded-r-lg disabled:opacity-30 transition-colors"
          title={`Step forward ${spanBadge}`}
          aria-label="Next time window"
        >
          ›
        </button>
      </div>

      {!value.presetMs && (
        <button
          type="button"
          onClick={() => onChange(makePresetWindow(span, anchorNow))}
          className="px-2 py-1 rounded-md border border-steel-2 bg-steel-0 hover:border-cool text-[11.5px] text-cool font-medium"
          title="Snap window to latest"
        >
          Latest ⇥
        </button>
      )}

      {/* Custom 24h-capped popover */}
      {open && (
        <div className="range-popup absolute left-0 top-[calc(100%+6px)] z-40 w-[330px] rounded-xl border border-steel-3 bg-steel-0 shadow-xl p-4 space-y-3">
          <div className="flex items-center justify-between">
            <span className="text-[12.5px] font-semibold">Custom time slot</span>
            <span className="px-2 py-0.5 rounded-full bg-[var(--color-tint-cool)] text-cool text-[10.5px] font-semibold">
              Max 24h window
            </span>
          </div>
          <p className="text-[11.5px] text-mist leading-snug">
            Choose up to 24 hours in your local time zone.
          </p>

          <div className="space-y-2 text-[12px]">
            <label className="block">
              <span className="text-[11px] font-medium text-mist block mb-1">From</span>
              <input
                type="datetime-local"
                value={draftFrom}
                onChange={(e) => {
                  const v = e.target.value;
                  setDraftFrom(v);
                  const a = fromLocalInput(v);
                  const b = fromLocalInput(draftTo);
                  if (a != null && b != null && b - a > MAX_WINDOW_MS) {
                    setDraftTo(toLocalInput(a + MAX_WINDOW_MS));
                    setClampedNotice(true);
                  } else {
                    setClampedNotice(false);
                  }
                }}
                className="w-full px-2.5 py-1.5 rounded-md border border-steel-3 bg-steel-1 text-ink num"
              />
            </label>
            <label className="block">
              <span className="text-[11px] font-medium text-mist block mb-1">To</span>
              <input
                type="datetime-local"
                value={draftTo}
                onChange={(e) => {
                  const v = e.target.value;
                  setDraftTo(v);
                  const a = fromLocalInput(draftFrom);
                  const b = fromLocalInput(v);
                  if (a != null && b != null && b - a > MAX_WINDOW_MS) {
                    setDraftFrom(toLocalInput(b - MAX_WINDOW_MS));
                    setClampedNotice(true);
                  } else {
                    setClampedNotice(false);
                  }
                }}
                className="w-full px-2.5 py-1.5 rounded-md border border-steel-3 bg-steel-1 text-ink num"
              />
            </label>
          </div>

          {clampedNotice && (
            <div className="px-2.5 py-1.5 rounded-md bg-[var(--color-tint-heat)] border border-[var(--color-line-heat)] text-[11.5px] text-[var(--color-heat-3)]">
              Adjusted to a 24-hour span (maximum allowed window).
            </div>
          )}

          <div className="flex items-center justify-end gap-2 pt-1">
            <button
              type="button"
              onClick={() => setOpen(false)}
              className="px-3 py-1.5 rounded-md border border-steel-2 text-[12px] text-mist hover:text-ink"
            >
              Cancel
            </button>
            <button
              type="button"
              onClick={applyCustom}
              className="px-3 py-1.5 rounded-md bg-ink text-steel-0 text-[12px] font-medium hover:opacity-90"
            >
              Apply slot
            </button>
          </div>
        </div>
      )}
    </div>
  );
}

export function initWindow(p0: URLSearchParams): TimeWindow {
  const f = Number(p0.get("from"));
  const t = Number(p0.get("to"));
  if (p0.has("from") && Number.isSafeInteger(f) && Number.isSafeInteger(t) && f >= 0 && t > f && t < 8.64e15 - MAX_WINDOW_MS) {
    const c = clampWindow(f, t);
    return { from: c.from, to: c.to, presetMs: null };
  }
  const preset = Number(p0.get("win"));
  if (Number.isSafeInteger(preset) && preset >= 60_000 && preset <= MAX_WINDOW_MS) {
    return makePresetWindow(preset);
  }
  // Default to Last 6 hours (rolling, snappy, strictly <= 24h)
  return makePresetWindow(6 * 60 * 60_000);
}
