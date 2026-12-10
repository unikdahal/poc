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
    const m = Math.floor(a / 60_000);
    const s = Math.round((a % 60_000) / 1000);
    return `${x < 0 ? "-" : ""}${m} min ${s} s`;
  }
  const h = Math.floor(a / 3_600_000);
  const m = Math.round((a % 3_600_000) / 60_000);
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
  [0x24, 0x16, 0x4a],
  [0x6b, 0x23, 0x70],
  [0xb6, 0x35, 0x3f],
  [0xea, 0x74, 0x26],
  [0xff, 0xd4, 0x86],
];

export function heatRgb(t: number): [number, number, number] {
  const x = Math.min(1, Math.max(0, t)) * (RAMP.length - 1);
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
  CRITICAL: "#ea7426",
  WARN: "#a8326a",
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
};
