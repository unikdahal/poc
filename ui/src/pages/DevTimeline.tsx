import { useMemo } from "react";
import type { TimelineData } from "../api";
import { Timeline } from "../components/Timeline";

/** Renderer benchmark: /dev/timeline?n=500000 draws synthetic tasks. */
export function DevTimeline({ search }: { search: string }) {
  const n = Number(new URLSearchParams(search).get("n") ?? 500000);
  const data = useMemo<TimelineData>(() => {
    const execs = 200;
    const start = new Float64Array(n);
    const duration = new Float32Array(n);
    const lane = new Int32Array(n);
    const stage = new Int32Array(n);
    const status = new Int32Array(n);
    const taskId = new Float64Array(n);
    let seed = 7;
    const rnd = () => ((seed = (seed * 1103515245 + 12345) & 0x7fffffff) / 0x7fffffff);
    for (let i = 0; i < n; i++) {
      taskId[i] = i;
      lane[i] = i % execs;
      stage[i] = Math.floor(i / 25000);
      start[i] = Math.floor(i / execs) * 400 + rnd() * 100;
      duration[i] = 300 * (rnd() < 0.01 ? 8 : 1) * (0.5 + rnd());
      status[i] = 0;
    }
    return {
      n, t0: 0, appStart: 0, appEnd: start[n - 1] + 3000,
      executors: Array.from({ length: execs }, (_, i) => ({ id: String(i + 1), cores: 4, host: null })),
      stages: Array.from({ length: Math.ceil(n / 25000) }, (_, i) => ({ stageId: i, attemptId: 0, name: `stage ${i}` })),
      statuses: ["SUCCESS", "FAILED", "KILLED", "RUNNING"],
      taskId, start, duration, lane, stage, status,
    };
  }, [n]);
  return (
    <div>
      <h1 className="text-[22px] font-semibold mb-4">Timeline renderer benchmark: {n.toLocaleString()} synthetic tasks</h1>
      <Timeline data={data} />
    </div>
  );
}
