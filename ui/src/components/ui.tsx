import type { ReactNode } from "react";
import { onLinkClick, withBase } from "../router";
import { severityColor } from "../format";

export function Link({ to, children, className = "" }: { to: string; children: ReactNode; className?: string }) {
  return (
    <a href={withBase(to)} onClick={(e) => onLinkClick(e, to)} className={className}>
      {children}
    </a>
  );
}

export function SeverityMark({ severity, label = false }: { severity: string | null | undefined; label?: boolean }) {
  const s = severity ?? "NONE";
  const text = s === "NONE" ? "No findings" : s === "CRITICAL" ? "Critical" : s === "WARN" ? "Warning" : "Info";
  return (
    <span className="inline-flex items-center gap-2" title={text}>
      <span
        aria-hidden
        className="inline-block h-3 w-1.5 rounded-[1px]"
        style={{ background: severityColor[s] ?? severityColor.NONE }}
      />
      {label && <span className="text-mist">{text}</span>}
    </span>
  );
}

export function Stat({ label, value, hint }: { label: string; value: ReactNode; hint?: string }) {
  return (
    <div className="min-w-0" title={hint}>
      <div className="num text-[22px] leading-tight font-medium text-ink">{value}</div>
      <div className="text-mist text-[13px]">{label}</div>
    </div>
  );
}

export function Empty({ title, children }: { title: string; children?: ReactNode }) {
  return (
    <div className="py-16 max-w-xl">
      <h2 className="text-lg font-medium mb-2">{title}</h2>
      <div className="text-mist">{children}</div>
    </div>
  );
}

export function ErrorNote({ error }: { error: string }) {
  return (
    <div role="alert" className="border-l-2 border-heat-2 pl-4 py-2 my-4 text-ink">
      {error}
    </div>
  );
}

export function Loading({ what }: { what: string }) {
  return (
    <div className="py-10 text-mist" aria-live="polite">
      Loading {what}…
    </div>
  );
}

export function Tabs<T extends string>({ tabs, value, onChange }: { tabs: { id: T; label: string; badge?: ReactNode }[]; value: T; onChange: (t: T) => void }) {
  return (
    <div role="tablist" className="flex gap-1 border-b border-steel-2">
      {tabs.map((t) => (
        <button
          key={t.id}
          role="tab"
          aria-selected={value === t.id}
          onClick={() => onChange(t.id)}
          className={`px-3 py-2 -mb-px border-b-2 transition-colors ${
            value === t.id ? "border-heat-3 text-ink" : "border-transparent text-mist hover:text-ink"
          }`}
        >
          {t.label}
          {t.badge != null && <span className="ml-2 num text-mist">{t.badge}</span>}
        </button>
      ))}
    </div>
  );
}
