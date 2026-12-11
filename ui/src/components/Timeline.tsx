import { SearchInput } from "./SearchInput";
import { useEffect, useMemo, useRef, useState } from "react";
import type { TimelineData } from "../api";
import { heatRgb, ms } from "../format";

/**
 * Task timeline drawn with WebGL2 instanced quads, so hundreds of thousands
 * of tasks pan and zoom smoothly. One row per task slot: each executor gets
 * as many rows as it ran tasks at once.
 *
 * Colour "slowness" compares each task with its stage's median, so
 * stragglers glow; "stage" colours by stage.
 */

const VS = `#version 300 es
in vec2 a_corner;
in float a_start;
in float a_startLo;
in float a_dur;
in float a_row;
in vec3 a_color;
uniform vec2 u_view;
uniform vec2 u_viewLo;
uniform float u_rowH;
uniform float u_rowOffset;
uniform vec2 u_size;
out vec3 v_color;
void main() {
  // starts and the view are split into a high and a low f32 each, so tasks
  // on an engine that has run for days still land on the right millisecond
  float span = (u_view.y - u_view.x) + (u_viewLo.y - u_viewLo.x);
  float x0 = ((a_start - u_view.x) + (a_startLo - u_viewLo.x)) / span * u_size.x;
  float w = max(a_dur / span * u_size.x, 1.0);
  float y0 = (a_row - u_rowOffset) * u_rowH + (u_rowH > 4.0 ? 1.0 : 0.0);
  float h = max(u_rowH - (u_rowH > 4.0 ? 2.0 : 0.0), 1.0);
  vec2 p = vec2(x0 + a_corner.x * w, y0 + a_corner.y * h);
  gl_Position = vec4(p.x / u_size.x * 2.0 - 1.0, 1.0 - p.y / u_size.y * 2.0, 0.0, 1.0);
  v_color = a_color;
}`;

const FS = `#version 300 es
precision mediump float;
in vec3 v_color;
out vec4 o;
void main() { o = vec4(v_color, 1.0); }`;

const STAGE_TONES: [number, number, number][] = [
  [0x79, 0xa8, 0xd9],
  [0x5f, 0x7f, 0xb0],
  [0x8f, 0xb8, 0xc9],
  [0x6a, 0x8c, 0x9e],
  [0xa3, 0x9c, 0xd0],
  [0x7d, 0x9b, 0x8a],
];

type Mode = "slowness" | "stage";

const ZOOM_PRESETS: { label: string; ms: number }[] = [
  { label: "5m", ms: 5 * 60_000 },
  { label: "15m", ms: 15 * 60_000 },
  { label: "1h", ms: 60 * 60_000 },
  { label: "6h", ms: 6 * 3_600_000 },
  { label: "24h", ms: 24 * 3_600_000 },
];

interface Layout {
  rows: Float32Array;
  rowCount: number;
  laneStart: { exec: string; row: number; rows: number }[];
  byRow: number[][]; // task indices per row, sorted by start
  end: number;
  failedIndices: number[];
  slowestIndex: number | null;
}

function layout(d: TimelineData): Layout {
  const order = Array.from({ length: d.n }, (_, i) => i).sort((a, b) => d.lane[a] - d.lane[b] || d.start[a] - d.start[b]);
  const rows = new Float32Array(d.n);
  const laneStart: Layout["laneStart"] = [];
  const byRow: number[][] = [];
  const failedIndices: number[] = [];
  let slowestIndex: number | null = null;
  let maxDur = -1;
  let base = 0;
  let i = 0;
  let end = 0;
  while (i < order.length) {
    const lane = d.lane[order[i]];
    const slotsEnd: number[] = [];
    let j = i;
    for (; j < order.length && d.lane[order[j]] === lane; j++) {
      const t = order[j];
      const s = d.start[t];
      const dur = d.duration[t];
      end = Math.max(end, s + dur);
      if (dur > maxDur) {
        maxDur = dur;
        slowestIndex = t;
      }
      const st = d.statuses[d.status[t]];
      if (st === "FAILED" || st === "KILLED") failedIndices.push(t);
      let slot = slotsEnd.findIndex((e) => e <= s);
      if (slot < 0) {
        slot = slotsEnd.length;
        slotsEnd.push(0);
      }
      slotsEnd[slot] = s + dur;
      rows[t] = base + slot;
      (byRow[base + slot] ??= []).push(t);
    }
    laneStart.push({ exec: d.executors[lane]?.id ?? "?", row: base, rows: slotsEnd.length });
    base += slotsEnd.length;
    i = j;
  }
  failedIndices.sort((a, b) => d.start[a] - d.start[b]);
  return { rows, rowCount: base, laneStart, byRow, end, failedIndices, slowestIndex };
}

function computeColors(d: TimelineData, mode: Mode, stageFilter: number | null): Float32Array {
  const c = new Float32Array(d.n * 3);
  if (mode === "stage") {
    for (let i = 0; i < d.n; i++) {
      const t = STAGE_TONES[Math.max(0, d.stage[i]) % STAGE_TONES.length];
      c.set([t[0] / 255, t[1] / 255, t[2] / 255], i * 3);
    }
  } else {
    const per = new Map<number, number[]>();
    for (let i = 0; i < d.n; i++) {
      const s = d.stage[i];
      if (!per.has(s)) per.set(s, []);
      per.get(s)!.push(d.duration[i]);
    }
    const med = new Map<number, number>();
    per.forEach((v, k) => {
      v.sort((a, b) => a - b);
      med.set(k, Math.max(1, v[Math.floor(v.length / 2)]));
    });
    for (let i = 0; i < d.n; i++) {
      const r = d.duration[i] / med.get(d.stage[i])!;
      const t = Math.min(1, Math.max(0, Math.log2(Math.max(r, 1)) / 4));
      const [rr, gg, bb] = heatRgb(0.12 + 0.88 * t);
      c.set([rr / 255, gg / 255, bb / 255], i * 3);
    }
  }
  for (let i = 0; i < d.n; i++) {
    const st = d.statuses[d.status[i]];
    if (st === "FAILED" || st === "KILLED") {
      c.set([0.93, 0.3, 0.33], i * 3);
    }
    if (stageFilter != null) {
      const sid = d.stages[d.stage[i]]?.stageId;
      if (sid !== stageFilter) {
        c[i * 3] = c[i * 3] * 0.25 + 0.22;
        c[i * 3 + 1] = c[i * 3 + 1] * 0.25 + 0.24;
        c[i * 3 + 2] = c[i * 3 + 2] * 0.25 + 0.28;
      }
    }
  }
  return c;
}

function fmtWallClock(t0: number, offsetMs: number): string {
  if (!t0) return ms(offsetMs);
  return new Date(t0 + offsetMs).toLocaleTimeString(undefined, { hour12: false, hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

interface GLState {
  gl: WebGL2RenderingContext;
  prog: WebGLProgram;
  vao: WebGLVertexArrayObject;
  colorBuf: WebGLBuffer;
  uView: WebGLUniformLocation | null;
  uViewLo: WebGLUniformLocation | null;
  uRowH: WebGLUniformLocation | null;
  uRowOffset: WebGLUniformLocation | null;
  uSize: WebGLUniformLocation | null;
}

const GUTTER = 96;
const AXIS = 26;

export function Timeline({ data, onTask }: { data: TimelineData; onTask?: (stage: { stageId: number; attemptId: number }) => void }) {
  const glRef = useRef<HTMLCanvasElement>(null);
  const overlayRef = useRef<HTMLCanvasElement>(null);
  const wrapRef = useRef<HTMLDivElement>(null);
  const [mode, setMode] = useState<Mode>("slowness");
  const [stageInput, setStageInput] = useState("");
  const [failedCursor, setFailedCursor] = useState(0);
  const stageFilter = useMemo(() => {
    const s = stageInput.trim();
    if (!s) return null;
    const n = Number(s);
    return Number.isInteger(n) && n >= 0 ? n : null;
  }, [stageInput]);

  const lay = useMemo(() => layout(data), [data]);
  const colorData = useMemo(() => computeColors(data, mode, stageFilter), [data, mode, stageFilter]);
  const view = useRef({ t0: 0, t1: Math.max(1, lay.end), rowOffset: 0 });
  const [, force] = useState(0);
  const [hover, setHover] = useState<{ x: number; y: number; i: number } | null>(null);
  const [fps, setFps] = useState<number | null>(null);
  const rowH = Math.max(2, Math.min(14, Math.floor(480 / Math.max(1, lay.rowCount))));
  const plotH = Math.min(560, Math.max(140, lay.rowCount * rowH));
  const glState = useRef<GLState | null>(null);
  const frame = useRef(0);
  const [noGL, setNoGL] = useState(false);

  useEffect(() => {
    // On engines running > 24h, default initial view to the most recent 24h slot so tasks remain readable.
    const cap = 24 * 3_600_000;
    const end = Math.max(1, lay.end) * 1.01;
    const start = end > cap ? end - cap : 0;
    view.current = { t0: start, t1: end, rowOffset: 0 };
    setFailedCursor(0);
  }, [lay]);

  // GL setup (falls back to Canvas 2D when WebGL2 is unavailable)
  useEffect(() => {
    if (noGL) {
      draw();
      return;
    }
    const canvas = glRef.current!;
    const gl = canvas.getContext("webgl2", { antialias: false, alpha: true });
    if (!gl || gl.isContextLost()) {
      setNoGL(true);
      return;
    }
    const created: WebGLBuffer[] = [];
    let prog: WebGLProgram | null = null;
    let vao: WebGLVertexArrayObject | null = null;
    try {
      const sh = (type: number, src: string) => {
        const s = gl.createShader(type)!;
        gl.shaderSource(s, src);
        gl.compileShader(s);
        if (!gl.getShaderParameter(s, gl.COMPILE_STATUS)) throw new Error(gl.getShaderInfoLog(s) || "shader compile failed");
        return s;
      };
      prog = gl.createProgram()!;
      gl.attachShader(prog, sh(gl.VERTEX_SHADER, VS));
      gl.attachShader(prog, sh(gl.FRAGMENT_SHADER, FS));
      gl.linkProgram(prog);
      if (!gl.getProgramParameter(prog, gl.LINK_STATUS)) throw new Error(gl.getProgramInfoLog(prog) || "link failed");
      vao = gl.createVertexArray()!;
      gl.bindVertexArray(vao);
      const buf = (arr: Float32Array, name: string, size: number, divisor: number) => {
        const b = gl.createBuffer()!;
        created.push(b);
        gl.bindBuffer(gl.ARRAY_BUFFER, b);
        gl.bufferData(gl.ARRAY_BUFFER, arr, gl.STATIC_DRAW);
        const loc = gl.getAttribLocation(prog!, name);
        gl.enableVertexAttribArray(loc);
        gl.vertexAttribPointer(loc, size, gl.FLOAT, false, 0, 0);
        gl.vertexAttribDivisor(loc, divisor);
        return b;
      };
      buf(new Float32Array([0, 0, 1, 0, 0, 1, 0, 1, 1, 0, 1, 1]), "a_corner", 2, 0);
      const hi = Float32Array.from(data.start);
      buf(hi, "a_start", 1, 1);
      buf(Float32Array.from(data.start, (s, i) => s - hi[i]), "a_startLo", 1, 1);
      buf(data.duration, "a_dur", 1, 1);
      buf(lay.rows, "a_row", 1, 1);
      const colorBuf = buf(colorData, "a_color", 3, 1);
      glState.current = {
        gl,
        prog,
        vao,
        colorBuf,
        uView: gl.getUniformLocation(prog, "u_view"),
        uViewLo: gl.getUniformLocation(prog, "u_viewLo"),
        uRowH: gl.getUniformLocation(prog, "u_rowH"),
        uRowOffset: gl.getUniformLocation(prog, "u_rowOffset"),
        uSize: gl.getUniformLocation(prog, "u_size"),
      };
    } catch (e) {
      console.warn("WebGL timeline unavailable, using Canvas 2D:", e);
      setNoGL(true);
      return;
    }
    draw();
    return () => {
      created.forEach((b) => gl.deleteBuffer(b));
      if (vao) gl.deleteVertexArray(vao);
      if (prog) gl.deleteProgram(prog);
      glState.current = null;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [data, lay, noGL]);

  // Upload updated colors without rebuilding WebGL buffers
  useEffect(() => {
    const s = glState.current;
    if (!s) return draw();
    s.gl.bindBuffer(s.gl.ARRAY_BUFFER, s.colorBuf);
    s.gl.bufferData(s.gl.ARRAY_BUFFER, colorData, s.gl.STATIC_DRAW);
    draw();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [colorData]);

  // Re-render crisply when container resizes
  useEffect(() => {
    const el = wrapRef.current;
    if (!el || typeof ResizeObserver === "undefined") return;
    const ro = new ResizeObserver(() => draw());
    ro.observe(el);
    return () => ro.disconnect();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [lay]);

  function draw() {
    cancelAnimationFrame(frame.current);
    frame.current = requestAnimationFrame(render);
  }

  function render2d() {
    const canvas = glRef.current;
    if (!canvas) return;
    const dpr = window.devicePixelRatio || 1;
    const w = canvas.clientWidth;
    const h = canvas.clientHeight;
    canvas.width = Math.round(w * dpr);
    canvas.height = Math.round(h * dpr);
    const g = canvas.getContext("2d");
    if (!g) return;
    g.scale(dpr, dpr);
    const v = view.current;
    const span = v.t1 - v.t0;
    const c = colorData;
    const pad = rowH > 4 ? 1 : 0;
    for (let i = 0; i < data.n; i++) {
      const x = ((data.start[i] - v.t0) / span) * w;
      const bw = Math.max((data.duration[i] / span) * w, 1);
      if (x > w || x + bw < 0) continue;
      const y = (lay.rows[i] - v.rowOffset) * rowH + pad;
      if (y > h || y + rowH < 0) continue;
      g.fillStyle = `rgb(${(c[i * 3] * 255) | 0},${(c[i * 3 + 1] * 255) | 0},${(c[i * 3 + 2] * 255) | 0})`;
      g.fillRect(x, y, bw, Math.max(rowH - 2 * pad, 1));
    }
    drawOverlay();
  }

  function render() {
    if (noGL) return render2d();
    const s = glState.current;
    const canvas = glRef.current;
    if (!s || !canvas) return;
    const { gl, prog, vao } = s;
    const dpr = window.devicePixelRatio || 1;
    const w = canvas.clientWidth;
    const h = canvas.clientHeight;
    if (canvas.width !== Math.round(w * dpr) || canvas.height !== Math.round(h * dpr)) {
      canvas.width = Math.round(w * dpr);
      canvas.height = Math.round(h * dpr);
    }
    gl.viewport(0, 0, canvas.width, canvas.height);
    gl.clearColor(0, 0, 0, 0);
    gl.clear(gl.COLOR_BUFFER_BIT);
    gl.useProgram(prog);
    gl.bindVertexArray(vao);
    const v = view.current;
    const [h0, h1] = [Math.fround(v.t0), Math.fround(v.t1)];
    gl.uniform2f(s.uView, h0, h1);
    gl.uniform2f(s.uViewLo, v.t0 - h0, v.t1 - h1);
    gl.uniform1f(s.uRowH, rowH * dpr);
    gl.uniform1f(s.uRowOffset, v.rowOffset);
    gl.uniform2f(s.uSize, canvas.width, canvas.height);
    gl.drawArraysInstanced(gl.TRIANGLES, 0, 6, data.n);
    drawOverlay();
  }

  function drawOverlay() {
    const c = overlayRef.current;
    if (!c) return;
    const dpr = window.devicePixelRatio || 1;
    const w = c.clientWidth;
    const h = c.clientHeight;
    c.width = Math.round(w * dpr);
    c.height = Math.round(h * dpr);
    const g = c.getContext("2d")!;
    g.scale(dpr, dpr);
    g.clearRect(0, 0, w, h);

    // Read active light/dark theme tokens so gridlines and labels have crisp contrast in both modes.
    const cs = getComputedStyle(document.documentElement);
    const mist = cs.getPropertyValue("--color-mist").trim() || "#8592a6";
    const gridLine = cs.getPropertyValue("--color-steel-2").trim() || "#232d3c";
    const laneLine = cs.getPropertyValue("--color-steel-3").trim() || "#33405a";

    g.font = "11.5px ui-monospace, SFMono-Regular, Menlo, monospace";
    const v = view.current;
    const pw = w - GUTTER;
    const span = v.t1 - v.t0;
    const steps = [1, 2, 5, 10, 20, 50, 100, 200, 500, 1e3, 2e3, 5e3, 1e4, 2e4, 3e4, 6e4, 12e4, 3e5, 6e5, 12e5, 18e5, 36e5, 72e5];
    const step = steps.find((s) => (s / span) * pw >= 100) ?? 144e5;
    g.fillStyle = mist;
    g.strokeStyle = gridLine;
    for (let t = Math.ceil(v.t0 / step) * step; t <= v.t1; t += step) {
      const x = GUTTER + ((t - v.t0) / span) * pw;
      g.beginPath();
      g.moveTo(x + 0.5, AXIS - 6);
      g.lineTo(x + 0.5, h);
      g.stroke();
      g.fillText(fmtWallClock(data.t0, t), x + 4, 15);
    }
    // executor labels
    g.fillStyle = mist;
    for (const l of lay.laneStart) {
      const y = AXIS + (l.row - v.rowOffset) * rowH;
      if (y + l.rows * rowH < AXIS || y > h) continue;
      g.strokeStyle = laneLine;
      g.beginPath();
      g.moveTo(0, y + 0.5);
      g.lineTo(w, y + 0.5);
      g.stroke();
      if (l.rows * rowH >= 12) g.fillText(l.exec === "driver" ? "driver" : `exec ${l.exec}`, 8, Math.max(y, AXIS) + 13);
    }
  }

  function focusTask(idx: number) {
    const start = data.start[idx];
    const dur = Math.max(data.duration[idx], 200);
    const pad = Math.max(dur * 6, 3_000);
    view.current.t0 = Math.max(0, start - pad);
    view.current.t1 = start + dur + pad;
    const row = lay.rows[idx];
    const visibleRows = plotH / rowH;
    const maxOff = Math.max(0, lay.rowCount - visibleRows);
    view.current.rowOffset = Math.min(maxOff, Math.max(0, row - visibleRows / 2));
    draw();
  }

  function zoomTail(windowMs: number | null) {
    const end = Math.max(1, lay.end) * 1.01;
    view.current = {
      t0: windowMs == null ? 0 : Math.max(0, end - windowMs),
      t1: end,
      rowOffset: 0,
    };
    draw();
  }

  // FPS probe for the acceptance check: time 60 redraws
  function measure() {
    let n = 0;
    const t = performance.now();
    const loop = () => {
      view.current.t0 += (view.current.t1 - view.current.t0) * 0.001;
      render();
      if (++n < 60) requestAnimationFrame(loop);
      else {
        const f = Math.round((60 * 1000) / (performance.now() - t));
        setFps(f);
        (window as unknown as { __emberFps?: number }).__emberFps = f;
      }
    };
    requestAnimationFrame(loop);
  }

  // interaction
  useEffect(() => {
    const el = wrapRef.current!;
    const onWheel = (e: WheelEvent) => {
      e.preventDefault();
      const r = el.getBoundingClientRect();
      const v = view.current;
      if (e.shiftKey || Math.abs(e.deltaX) > Math.abs(e.deltaY)) {
        const d = ((e.deltaX || e.deltaY) / (r.width - GUTTER)) * (v.t1 - v.t0);
        v.t0 += d;
        v.t1 += d;
      } else {
        const f = Math.exp(e.deltaY * 0.0015);
        const tx = v.t0 + ((e.clientX - r.left - GUTTER) / (r.width - GUTTER)) * (v.t1 - v.t0);
        v.t0 = tx - (tx - v.t0) * f;
        v.t1 = tx + (v.t1 - tx) * f;
        if (v.t1 - v.t0 < 1) v.t1 = v.t0 + 1;
      }
      draw();
    };
    el.addEventListener("wheel", onWheel, { passive: false });
    return () => el.removeEventListener("wheel", onWheel);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [lay]);

  const drag = useRef<{ x: number; y: number; t0: number; t1: number; ro: number } | null>(null);

  function pick(px: number, py: number): number | null {
    const v = view.current;
    const r = glRef.current!.getBoundingClientRect();
    const row = Math.floor((py - AXIS) / rowH + v.rowOffset);
    const t = v.t0 + (px / r.width) * (v.t1 - v.t0);
    const tasks = lay.byRow[row];
    if (!tasks) return null;
    const tol = ((v.t1 - v.t0) / r.width) * 2;
    let lo = 0;
    let hi = tasks.length - 1;
    while (lo < hi) {
      const mid = (lo + hi + 1) >> 1;
      if (data.start[tasks[mid]] <= t + tol) lo = mid;
      else hi = mid - 1;
    }
    for (let k = lo; k >= 0 && k >= lo - 3; k--) {
      const i = tasks[k];
      if (data.start[i] - tol <= t && t <= data.start[i] + Math.max(data.duration[i], 0) + tol) return i;
    }
    return null;
  }

  const hv = hover ? hover.i : null;
  const stageOf = (i: number) => data.stages[data.stage[i]];
  return (
    <div>
      <div className="flex flex-wrap items-center gap-2.5 mb-3 text-[12.5px]">
        <span className="text-mist num">
          {data.n.toLocaleString()} tasks · {lay.laneStart.length} {lay.laneStart.length === 1 ? "executor" : "executors"}
          {noGL && " (Canvas 2D)"}
        </span>

        {/* Stage highlighter */}
        <SearchInput
          type="text"
          inputMode="numeric"
          value={stageInput}
          onCommit={setStageInput}
          placeholder="Highlight stage #"
          aria-label="Highlight stage ID"
          className="w-32 px-2 py-1 rounded-md border border-steel-2 bg-steel-0 text-[12px] code focus:outline-none focus:border-cool"
        />

        {/* Quick jump to failed or slowest straggler */}
        {lay.failedIndices.length > 0 && (
          <button
            type="button"
            onClick={() => {
              const idx = lay.failedIndices[failedCursor % lay.failedIndices.length];
              focusTask(idx);
              setFailedCursor((c) => (c + 1) % lay.failedIndices.length);
            }}
            className="px-2.5 py-1 rounded-md border border-fail/30 bg-[var(--color-tint-fail)] text-fail font-medium hover:brightness-95"
            title="Zoom to next failed/killed task"
          >
            Failed ({lay.failedIndices.length}) →
          </button>
        )}
        {lay.slowestIndex != null && (
          <button
            type="button"
            onClick={() => focusTask(lay.slowestIndex!)}
            className="px-2.5 py-1 rounded-md border border-steel-2 bg-steel-0 hover:border-cool text-ink"
            title={`Zoom to longest task (${ms(data.duration[lay.slowestIndex])})`}
          >
            Slowest ({ms(data.duration[lay.slowestIndex])})
          </button>
        )}

        {/* Quick tail zoom presets */}
        <div className="flex items-center rounded-md border border-steel-2 bg-steel-1 p-0.5 ml-auto">
          {ZOOM_PRESETS.map((z) => (
            <button
              key={z.label}
              type="button"
              onClick={() => zoomTail(z.ms)}
              className="px-2 py-0.5 rounded text-[11.5px] text-mist hover:text-ink hover:bg-steel-0 transition-colors"
              title={`Zoom to last ${z.label}`}
            >
              {z.label}
            </button>
          ))}
          <button
            type="button"
            onClick={() => zoomTail(null)}
            className="px-2 py-0.5 rounded text-[11.5px] text-mist hover:text-ink hover:bg-steel-0 transition-colors"
            title="Fit all retained tasks"
          >
            Fit
          </button>
        </div>

        <div className="flex gap-1 rounded-md border border-steel-2 bg-steel-1 p-0.5" role="radiogroup" aria-label="Colour tasks by">
          {(["slowness", "stage"] as Mode[]).map((m) => (
            <button
              key={m}
              role="radio"
              aria-checked={mode === m}
              onClick={() => setMode(m)}
              className={`px-2 py-0.5 rounded text-[12px] transition-colors ${mode === m ? "bg-steel-0 text-ink font-medium shadow-xs" : "text-mist hover:text-ink"}`}
            >
              {m === "slowness" ? "Straggler heat" : "By stage"}
            </button>
          ))}
        </div>
        <button className="text-mist hover:text-ink text-[12px]" onClick={measure} title="Redraw 60 frames and report frames per second">
          {fps ? `${fps} fps` : "FPS"}
        </button>
      </div>
      <div
        ref={wrapRef}
        className="relative select-none rounded-xl bg-steel-1 border border-steel-2 cursor-grab active:cursor-grabbing overflow-hidden shadow-xs"
        style={{ height: plotH + AXIS }}
        onMouseDown={(e) => {
          drag.current = { x: e.clientX, y: e.clientY, t0: view.current.t0, t1: view.current.t1, ro: view.current.rowOffset };
        }}
        onMouseMove={(e) => {
          const r = e.currentTarget.getBoundingClientRect();
          if (drag.current) {
            const d = drag.current;
            const dt = ((e.clientX - d.x) / (r.width - GUTTER)) * (d.t1 - d.t0);
            view.current.t0 = d.t0 - dt;
            view.current.t1 = d.t1 - dt;
            const maxOff = Math.max(0, lay.rowCount - plotH / rowH);
            view.current.rowOffset = Math.min(maxOff, Math.max(0, d.ro - (e.clientY - d.y) / rowH));
            draw();
            setHover(null);
            return;
          }
          const px = e.clientX - r.left - GUTTER;
          const py = e.clientY - r.top;
          const i = px > 0 && py > AXIS ? pick(px, py) : null;
          setHover(i == null ? null : { x: e.clientX - r.left, y: py, i });
        }}
        onMouseUp={(e) => {
          const d = drag.current;
          drag.current = null;
          if (d && Math.abs(e.clientX - d.x) < 3 && Math.abs(e.clientY - d.y) < 3 && hv != null && onTask) onTask(stageOf(hv));
          force((x) => x + 1);
        }}
        onMouseLeave={() => {
          drag.current = null;
          setHover(null);
        }}
      >
        <canvas ref={glRef} className="absolute" style={{ left: GUTTER, top: AXIS, width: `calc(100% - ${GUTTER}px)`, height: plotH }} />
        <canvas ref={overlayRef} className="absolute inset-0 pointer-events-none" style={{ width: "100%", height: "100%" }} />
        {hv != null && hover && (
          <div
            className="absolute z-10 pointer-events-none bg-steel-0 border border-steel-3 rounded-lg px-3 py-2 text-[12px] num leading-relaxed shadow-md"
            style={{
              left: Math.min(hover.x + 14, Math.max(8, (wrapRef.current?.clientWidth ?? 600) - 256)),
              top: Math.min(hover.y + 14, Math.max(8, plotH + AXIS - 84)),
            }}
          >
            <div className="font-semibold text-ink">
              Task {data.taskId[hv]} · Stage {stageOf(hv)?.stageId}
              {stageOf(hv)?.attemptId ? `.${stageOf(hv).attemptId}` : ""}
            </div>
            <div className="text-mist">
              {ms(data.duration[hv])} on exec {data.executors[data.lane[hv]]?.id} ·{" "}
              <span className={data.statuses[data.status[hv]] === "FAILED" ? "text-fail font-medium" : ""}>
                {data.statuses[data.status[hv]].toLowerCase()}
              </span>
            </div>
            <div className="text-faint">
              {fmtWallClock(data.t0, data.start[hv])} (+{ms(data.start[hv])})
            </div>
          </div>
        )}
      </div>
      <p className="mt-2 text-[12px] text-mist">Scroll to zoom · Shift+scroll or drag to pan · Click any task to open its stage.</p>
    </div>
  );
}
