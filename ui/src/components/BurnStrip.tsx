import { useEffect, useRef, useState } from "react";
import type { UtilSeries } from "../api";
import { heatRgb, ms } from "../format";
import { cssVar, useTheme } from "../theme";

/**
 * Cores over the life of the run: the full bar is what was allocated, the
 * lit part is what tasks actually used. Busy time glows; idle cores stay cold.
 */
export function BurnStrip({ data, height = 56 }: { data: UtilSeries; height?: number }) {
  const ref = useRef<HTMLCanvasElement>(null);
  const [hover, setHover] = useState<{ x: number; w: number; i: number } | null>(null);
  const s = data.series;
  const maxAlloc = Math.max(1, ...s.map((b) => b.allocated_cores));
  const theme = useTheme();

  useEffect(() => {
    const c = ref.current;
    if (!c) return;
    const draw = () => {
      const dpr = window.devicePixelRatio || 1;
      const w = c.clientWidth;
      c.width = w * dpr;
      c.height = height * dpr;
      const g = c.getContext("2d")!;
      g.scale(dpr, dpr);
      g.clearRect(0, 0, w, height);
      const bw = w / Math.max(1, s.length);
      const idle = cssVar("--color-steel-2");
      s.forEach((b, i) => {
        const x = i * bw;
        const ah = (b.allocated_cores / maxAlloc) * (height - 2);
        const busy = Math.min(b.busy_cores, b.allocated_cores || b.busy_cores);
        const bh = (busy / maxAlloc) * (height - 2);
        const ratio = b.allocated_cores > 0 ? busy / b.allocated_cores : 0;
        g.fillStyle = idle;
        g.fillRect(x, height - ah, Math.ceil(bw), ah);
        const [r, gg, bb] = heatRgb(0.35 + 0.65 * ratio);
        g.fillStyle = `rgb(${r | 0},${gg | 0},${bb | 0})`;
        g.fillRect(x, height - bh, Math.ceil(bw), bh);
      });
    };
    draw();
    const ro = new ResizeObserver(draw);
    ro.observe(c);
    return () => ro.disconnect();
  }, [s, height, maxAlloc, theme]);

  const b = hover ? s[hover.i] : null;
  const utilPct = b && b.allocated_cores > 0 ? Math.round((Math.min(b.busy_cores, b.allocated_cores) / b.allocated_cores) * 100) : 0;
  const clampedLeft = hover ? Math.min(Math.max(hover.x, 120), Math.max(120, hover.w - 120)) : 0;

  return (
    <div className="relative">
      <canvas
        ref={ref}
        style={{ width: "100%", height }}
        className="rounded-md cursor-crosshair"
        role="img"
        aria-label={`Core usage over time: ${Math.round((1 - data.summary.idle_fraction) * 100)}% of allocated core time was busy`}
        onMouseMove={(e) => {
          const r = e.currentTarget.getBoundingClientRect();
          const i = Math.floor(((e.clientX - r.left) / r.width) * s.length);
          if (i >= 0 && i < s.length) setHover({ x: e.clientX - r.left, w: r.width, i });
        }}
        onMouseLeave={() => setHover(null)}
      />
      {hover && (
        <div
          aria-hidden
          className="absolute top-0 bottom-0 w-px bg-ink/45 pointer-events-none"
          style={{ left: hover.x }}
        />
      )}
      {b && hover && (
        <div
          className="absolute -top-2 pointer-events-none bg-steel-0 border border-steel-3 shadow-md rounded-lg px-2.5 py-1 text-[12px] num whitespace-nowrap z-20"
          style={{ left: clampedLeft, transform: "translate(-50%, -100%)" }}
        >
          <span className="font-semibold text-ink">
            {new Date(b.t).toLocaleTimeString(undefined, { hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false })}
          </span>
          <span className="text-mist mx-1.5">·</span>
          <span>
            {b.busy_cores.toFixed(1)} / {b.allocated_cores.toFixed(0)} cores ({utilPct}%)
          </span>
          <span className="text-mist ml-1.5">({ms(b.t - data.summary.app_start_ms)} in)</span>
        </div>
      )}
    </div>
  );
}
