export function bytes(b: number | null | undefined): string {
  if (b == null || Number.isNaN(b)) return "–";
  const u = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
  let v = Math.abs(b);
  let i = 0;
  while (v >= 1024 && i < u.length - 1) {
    v /= 1024;
    i++;
  }
  const s = i === 0 ? v.toFixed(0) : v >= 100 ? v.toFixed(0) : v.toFixed(1);
  return `${b < 0 ? "-" : ""}${s} ${u[i]}`;
}

export function ms(x: number | null | undefined): string {
  if (x == null || Number.isNaN(x)) return "–";
  const a = Math.abs(x);
  if (a < 1000) return `${Math.round(x)} ms`;
  if (a < 60_000) return `${(x / 1000).toFixed(a < 10_000 ? 1 : 0)} s`;
  if (a < 3_600_000) {
    const total = Math.round(a / 1000);
    const m = Math.floor(total / 60);
    const s = total % 60;
    return `${x < 0 ? "-" : ""}${m} min ${s} s`;
  }
  const total = Math.round(a / 60_000);
  const h = Math.floor(total / 60);
  const m = total % 60;
  return `${x < 0 ? "-" : ""}${h} h ${m} min`;
}

export function usd(x: number | null | undefined): string {
  if (x == null) return "–";
  if (x < 0.01 && x > 0) return "< $0.01";
  return `$${x.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
}

export function count(x: number | null | undefined): string {
  if (x == null) return "–";
  return x.toLocaleString();
}

export function pct(x: number | null | undefined, digits = 0): string {
  if (x == null) return "–";
  return `${(x * 100).toFixed(digits)}%`;
}

export function when(t: number | null | undefined): string {
  if (!t || t < 0) return "–";
  const d = new Date(t);
  const today = new Date();
  const time = d.toLocaleTimeString(undefined, { hour: "2-digit", minute: "2-digit" });
  if (d.toDateString() === today.toDateString()) return `today ${time}`;
  return `${d.toLocaleDateString(undefined, { month: "short", day: "numeric", year: d.getFullYear() === today.getFullYear() ? undefined : "numeric" })} ${time}`;
}

/** Thermal ramp: 0 = cold (deep indigo) … 1 = hottest (pale gold). */
const RAMP: [number, number, number][] = [
  // cool to hot on a light page: pale sand, amber, orange, rust, oxblood
  [0xfd, 0xec, 0xcc],
  [0xf6, 0xc2, 0x7a],
  [0xe3, 0x76, 0x2d],
  [0xc4, 0x42, 0x1b],
  [0x8f, 0x1f, 0x0c],
];

export function heatRgb(t: number): [number, number, number] {
  // a skipped stage has no times, so its share of the longest is NaN
  const x = Math.min(1, Math.max(0, t || 0)) * (RAMP.length - 1);
  const i = Math.min(RAMP.length - 2, Math.floor(x));
  const f = x - i;
  const a = RAMP[i];
  const b = RAMP[i + 1];
  return [a[0] + (b[0] - a[0]) * f, a[1] + (b[1] - a[1]) * f, a[2] + (b[2] - a[2]) * f];
}

export function heat(t: number): string {
  const [r, g, b] = heatRgb(t);
  return `rgb(${r | 0}, ${g | 0}, ${b | 0})`;
}

export const severityColor: Record<string, string> = {
  CRITICAL: "#d63c2f",
  WARN: "#ea8a1f",
  INFO: "#79a8d9",
  NONE: "#33405a",
};

export const categoryName: Record<string, string> = {
  SKEW: "Skewed tasks",
  SPILL: "Disk spill",
  GC: "GC time",
  OOM: "Executors killed",
  SMALL_FILES: "Small files",
  IDLE: "Idle cores",
  BROADCAST: "Missed broadcast",
  STREAMING: "Streaming backlog",
};

/**
 * Spark error messages put the cause after a long prefix ("Job aborted due to
 * stage failure: Task 0 in stage 667.0 failed … (executor driver): ") and
 * follow it with a stack trace. `summary` is the root cause, the last
 * `SomeException: message` before the stack trace (of the deepest
 * "Caused by:" when there is one), with the class shortened;
 * `detail` is the whole message when it says more than the summary.
 */
export function errorParts(msg: string): { summary: string; detail: string | null } {
  // the deepest "Caused by:" is the root cause; otherwise the first line
  const caused = [...msg.matchAll(/(?:^|\n)\s*Caused by:\s*([^\n]*)/g)].pop()?.[1];
  const head = (caused ?? msg).split(/\r?\n|\s+at\s+[\w$.]+\(/)[0].trim();
  const causes = [...head.matchAll(/(?:^|[\s(:])((?:[a-zA-Z_$][\w$]*\.)*([A-Z][\w$]*(?:Exception|Error)))(?=:\s|$)/g)];
  let summary = head;
  const last = causes.pop();
  if (last?.index !== undefined) {
    const start = last.index + last[0].indexOf(last[1]);
    summary = last[2] + head.slice(start + last[1].length);
  }
  summary = summary.trim() || msg.trim();
  return { summary, detail: msg.trim() === summary ? null : msg.trim() };
}

/** An engine's name for people: Kyuubi and Thrift Server engines carry their
 *  main class unless somebody named them. */
export function engineName(name: string): string {
  if (/^org\.apache\.kyuubi\.engine\.spark\.SparkSQLEngine$/.test(name)) return "Kyuubi SQL engine";
  if (/HiveThriftServer2$/.test(name)) return "Spark Thrift Server";
  return name;
}

/** Table names without Spark's default catalog prefix. */
export function tableName(t: string): string {
  return t.replace(/^spark_catalog\./, "");
}
