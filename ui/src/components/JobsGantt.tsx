import { useEffect, useMemo, useRef, useState } from "react";
import { count, ms } from "../format";
import { cssVar, useTheme } from "../theme";

export interface GanttJob {
  id: number;
  name: string;
  status: string;
  tasks: number;
  start: number;
  /** null: still running */
  end: number | null;
}

const COLOR: Record<string, string> = { SUCCEEDED: "--color-ok", FAILED: "--color-fail", RUNNING: "--color-run" };
const MAX_LANES = 40;

/** Each job in the first lane that is free when it starts. */
function pack(jobs: GanttJob[], t1: number) {
  const ends: number[] = [];
  const boxes = [...jobs].sort((a, b) => a.start - b.start).map((job) => {
    const end = Math.max(job.end ?? t1, job.start);
    let lane = ends.findIndex((e) => e <= job.start);
    if (lane < 0) lane = ends.length;
    ends[lane] = end;
    return { job, end, lane };
  });
  return { boxes, lanes: Math.min(MAX_LANES, Math.max(1, ends.length)), hidden: boxes.filter((b) => b.lane >= MAX_LANES).length };
}

/**
 * Every job of the run on one time axis, drawn on a canvas so that thousands
 * of jobs cost no more than a few. Failed jobs are drawn last and never
 * thinner than two pixels: one failure among a thousand jobs stays visible.
 */
export function JobsGantt({ jobs, t0, t1, onJob }: { jobs: GanttJob[]; t0: number; t1: number; onJob?: (id: number) => void }) {
  const canvas = useRef<HTMLCanvasElement>(null);
  const theme = useTheme();
  const [hover, setHover] = useState<{ x: number; width: number; box: ReturnType<typeof pack>["boxes"][number] } | null>(null);
  const { boxes, lanes, hidden } = useMemo(() => pack(jobs, t1), [jobs, t1]);
  const span = Math.max(1, t1 - t0);
  const row = lanes > 24 ? 6 : lanes > 10 ? 9 : 14;
  const height = lanes * (row + 3) + 8;

  useEffect(() => {
    const c = canvas.current!;
    const draw = () => {
      const dpr = window.devicePixelRatio || 1;
      const width = c.clientWidth;
      c.width = Math.round(width * dpr);
      c.height = Math.round(height * dpr);
      const g = c.getContext("2d")!;
      g.scale(dpr, dpr);
      g.clearRect(0, 0, width, height);
      for (const status of ["SUCCEEDED", "UNKNOWN", "RUNNING", "FAILED"]) {
        g.fillStyle = cssVar(COLOR[status] ?? "--color-faint");
        g.globalAlpha = status === "SUCCEEDED" ? 0.8 : 1;
        for (const b of boxes) {
          if (b.job.status !== status || b.lane >= MAX_LANES) continue;
          const x = ((b.job.start - t0) / span) * width;
          const w = ((b.end - b.job.start) / span) * width;
          g.fillRect(x, 4 + b.lane * (row + 3), Math.max(status === "FAILED" ? 2 : 1, w - (w > 4 ? 1 : 0)), row);
        }
      }
      g.globalAlpha = 1;
    };
    draw();
    const observer = new ResizeObserver(draw);
    observer.observe(c);
    return () => observer.disconnect();
  }, [boxes, t0, span, row, height, theme]);

  /** The job under the pointer, or the nearest one in that lane within 4 px. */
  const at = (e: React.MouseEvent) => {
    const r = canvas.current!.getBoundingClientRect();
    const lane = Math.floor((e.clientY - r.top - 4) / (row + 3));
    const t = t0 + ((e.clientX - r.left) / r.width) * span;
    const slack = (4 / r.width) * span;
    let best: (typeof boxes)[number] | null = null;
    let gap = slack;
    for (const b of boxes) {
      if (b.lane !== lane) continue;
      const d = t < b.job.start ? b.job.start - t : t > b.end ? t - b.end : 0;
      if (d <= gap) [best, gap] = [b, d];
    }
    return { x: e.clientX - r.left, width: r.width, box: best };
  };

  const failed = jobs.filter((j) => j.status === "FAILED").length;
  return (
    <div className="relative">
      <canvas
        ref={canvas}
        role="img"
        aria-label={`${jobs.length} jobs over ${ms(span)}, ${failed} failed`}
        className="block w-full bg-steel-1 rounded-lg"
        style={{ height, cursor: hover && onJob ? "pointer" : undefined }}
        onMouseMove={(e) => {
          const h = at(e);
          setHover(h.box ? { ...h, box: h.box } : null);
        }}
        onMouseLeave={() => setHover(null)}
        onClick={(e) => {
          const { box } = at(e);
          if (box) onJob?.(box.job.id);
        }}
      />
      {hover && (
        <div
          className="absolute bottom-full mb-1 z-20 pointer-events-none bg-steel-0 border border-steel-3 shadow-md rounded-lg px-3 py-2 text-[12px] w-[280px]"
          style={{ left: Math.min(Math.max(hover.x - 140, 0), Math.max(0, hover.width - 280)) }}
        >
          <div className="font-semibold num">
            Job {hover.box.job.id} <span className="font-normal" style={{ color: `var(${COLOR[hover.box.job.status] ?? "--color-mist"})` }}>{hover.box.job.status.toLowerCase()}</span>
          </div>
          <div className="truncate code text-[11.5px]">{hover.box.job.name}</div>
          <div className="text-mist num">
            {ms(hover.box.end - hover.box.job.start)} · {count(hover.box.job.tasks)} tasks · starts {ms(hover.box.job.start - t0)} in
          </div>
        </div>
      )}
      {hidden > 0 && <div className="text-[11.5px] text-mist mt-1">{count(hidden)} more jobs ran at the same time than fit here. The Jobs tab lists all of them.</div>}
    </div>
  );
}
