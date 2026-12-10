import { useEffect, useRef, useState } from "react";
import type { UtilSeries } from "../api";
import { heatRgb, ms } from "../format";

/**
 * Cores over the life of the run: the full bar is what was allocated, the
 * lit part is what tasks actually used. Busy time glows; idle cores stay cold.
 */
export function BurnStrip({ data, height = 56 }: { data: UtilSeries; height?: number }) {
  const ref = useRef<HTMLCanvasElement>(null);
  const [hover, setHover] = useState<{ x: number; i: number } | null>(null);
  const s = data.series;
  const maxAlloc = Math.max(1, ...s.map((b) => b.allocated_cores));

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
      s.forEach((b, i) => {
        const x = i * bw;
        const ah = (b.allocated_cores / maxAlloc) * (height - 2);
        const busy = Math.min(b.busy_cores, b.allocated_cores || b.busy_cores);
        const bh = (busy / maxAlloc) * (height - 2);
        const ratio = b.allocated_cores > 0 ? busy / b.allocated_cores : 0;
        g.fillStyle = "#e3e6ec"; // allocated but idle: light grey under the heat of busy cores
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
  }, [s, height, maxAlloc]);

  const b = hover ? s[hover.i] : null;
  return (
    <div className="relative">
      <canvas
        ref={ref}
        style={{ width: "100%", height }}
        role="img"
        aria-label={`Core usage over time: ${Math.round((1 - data.summary.idle_fraction) * 100)}% of allocated core time was busy`}
        onMouseMove={(e) => {
          const r = e.currentTarget.getBoundingClientRect();
          const i = Math.floor(((e.clientX - r.left) / r.width) * s.length);
          if (i >= 0 && i < s.length) setHover({ x: e.clientX - r.left, i });
        }}
        onMouseLeave={() => setHover(null)}
      />
      {b && hover && (
        <div
          className="absolute -top-2 -translate-y-full pointer-events-none bg-steel-2 border border-steel-3 rounded px-2 py-1 text-[12.5px] num whitespace-nowrap"
          style={{ left: Math.min(hover.x, 9999), transform: `translate(-50%, -100%)` }}
        >
          {ms(b.t - data.summary.app_start_ms)} in: {b.busy_cores.toFixed(1)} of {b.allocated_cores.toFixed(0)} cores busy
        </div>
      )}
    </div>
  );
}
