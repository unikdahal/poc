import { useEffect, useState } from "react";
import { Icon, type Glyph } from "../components/Icon";
import { Link } from "../components/ui";
import type { TimeWindow } from "../components/TimeWindowPicker";

export function Views({ view, slot, filters }: { view: string; slot: TimeWindow; filters?: URLSearchParams }) {
  const query = new URLSearchParams({ from: String(slot.from), to: String(slot.to) });
  for (const k of ["q", "user", "app", "min", "fp"]) {
    const v = filters?.get(k);
    if (v) query.set(k, v);
  }
  const tabs = [
    ["failed", "Failed queries", "alert"],
    ["recovered", "Recovered queries", "check"],
    ["events", "Spark events", "activity"],
  ] as const;
  return <nav className="failure-views" aria-label="Failure views">
    {tabs.map(([id, label, icon]) => <Link key={id} current={id === view} to={id === "events" ? "/failures/events" :
      `/failures${id === "failed" ? "" : "/recovered"}?${query}`}>
      <Icon name={icon} size={15} />{label}
    </Link>)}
  </nav>;
}

export function Copy({ text, label }: { text: string; label: string }) {
  const [status, setStatus] = useState("");
  useEffect(() => setStatus(""), [text]);
  useEffect(() => {
    if (!status) return;
    const timer = window.setTimeout(() => setStatus(""), 2200);
    return () => window.clearTimeout(timer);
  }, [status]);
  return <button className="control" onClick={async () => {
    try {
      await navigator.clipboard.writeText(text);
      setStatus("Copied");
    } catch {
      setStatus("Copy failed");
    }
  }}><Icon name={status === "Copied" ? "check" : "link"} size={15} />{status || label}</button>;
}

export function Metric({ icon, label, value, hint }: { icon: Glyph; label: string; value: string; hint?: string }) {
  return <div title={hint}><span><Icon name={icon} size={16} />{label}</span><strong>{value}</strong></div>;
}
