import { useState, type ReactNode } from "react";
import { onLinkClick, withBase } from "../router";
import { severityColor } from "../format";

export function Link({ to, children, current, className = "", title }: { to: string; current?: boolean; children: ReactNode; className?: string; title?: string }) {
  return (
    <a aria-current={current ? "page" : undefined} href={withBase(to)} onClick={(e) => onLinkClick(e, to)} className={className} title={title}>
      {children}
    </a>
  );
}

export function SeverityMark({ severity, label = false }: { severity: string | null | undefined; label?: boolean }) {
  const s = severity ?? "NONE";
  const text = s === "NONE" ? "Clean" : s === "CRITICAL" ? "Critical" : s === "WARN" ? "Warning" : "Info";
  const pillClass =
    s === "CRITICAL"
      ? "bg-[var(--color-tint-fail)] text-[var(--color-ink-fail)] border-[var(--color-line-fail)]"
      : s === "WARN"
        ? "bg-[var(--color-tint-heat)] text-[var(--color-heat-3)] border-[var(--color-line-heat)]"
        : s === "INFO"
          ? "bg-[var(--color-tint-cool)] text-cool border-steel-2"
          : "bg-steel-1 text-mist border-steel-2";

  if (!label) {
    return (
      <span className="inline-flex items-center justify-center" title={text}>
        <span
          aria-hidden
          className="inline-block h-2.5 w-2.5 rounded-full"
          style={{ background: severityColor[s] ?? severityColor.NONE }}
        />
      </span>
    );
  }

  return (
    <span
      className={`inline-flex items-center gap-1.5 px-2 py-0.5 rounded-full border text-[11px] font-semibold ${pillClass}`}
      title={text}
    >
      <span
        aria-hidden
        className="inline-block h-1.5 w-1.5 rounded-full"
        style={{ background: severityColor[s] ?? severityColor.NONE }}
      />
      <span>{text}</span>
    </span>
  );
}

export function Stat({
  label,
  value,
  sub,
  hint,
  tone = "default",
}: {
  label: string;
  value: ReactNode;
  sub?: ReactNode;
  hint?: string;
  tone?: "default" | "warn" | "fail" | "ok";
}) {
  const valueTone =
    tone === "fail"
      ? "text-fail"
      : tone === "warn"
        ? "text-[var(--color-heat-3)]"
        : tone === "ok"
          ? "text-ok"
          : "text-ink";
  return (
    <div
      className="min-w-0 rounded-lg border border-steel-2 bg-steel-0 px-4 py-3 shadow-[0_1px_2px_rgba(0,0,0,0.03)]"
      title={hint}
    >
      <div className="text-mist text-[12px] truncate">{label}</div>
      <div className={`num text-[21px] leading-tight font-semibold mt-1 truncate ${valueTone}`}>{value}</div>
      {sub != null && <div className="text-[11.5px] text-mist num mt-0.5 truncate">{sub}</div>}
    </div>
  );
}

export function CopyButton({
  text,
  label = "Copy",
  copiedLabel = "Copied",
  className = "",
}: {
  text: string;
  label?: string;
  copiedLabel?: string;
  className?: string;
}) {
  const [status, setStatus] = useState<"copied" | "blocked" | null>(null);
  return (
    <button
      type="button"
      aria-live="polite"
      onClick={async (e) => {
        e.stopPropagation();
        try {
          await navigator.clipboard.writeText(text);
          setStatus("copied");
        } catch {
          setStatus("blocked");
        }
        setTimeout(() => setStatus(null), 1800);
      }}
      className={`inline-flex items-center gap-1 px-2 py-1 rounded-md border border-steel-2 bg-steel-0 hover:border-steel-3 text-[12px] text-mist hover:text-ink transition-colors ${className}`}
    >
      {status === "copied" ? copiedLabel : status === "blocked" ? "Copy blocked" : label}
    </button>
  );
}

export function Empty({ title, children }: { title: string; children?: ReactNode }) {
  return (
    <div className="rounded-xl border border-dashed border-steel-3 bg-steel-0 px-8 py-12 max-w-2xl my-4">
      <h2 className="text-[16px] font-semibold mb-1.5 text-ink">{title}</h2>
      <div className="text-[13.5px] text-mist leading-relaxed">{children}</div>
    </div>
  );
}

export function ErrorNote({ error }: { error: string }) {
  return (
    <div
      role="alert"
      className="rounded-lg border border-[var(--color-line-fail)] bg-[var(--color-tint-fail)] px-4 py-3 my-4 text-[13.5px] text-[var(--color-ink-fail)] flex items-start gap-2.5"
    >
      <span aria-hidden className="font-bold shrink-0">
        !
      </span>
      <span className="break-words">{error}</span>
    </div>
  );
}

export function Loading({ what }: { what: string }) {
  return (
    <div className="py-8 space-y-3 max-w-3xl" aria-live="polite">
      <div className="flex items-center gap-2.5 text-[13px] text-mist">
        <span className="inline-block w-3.5 h-3.5 rounded-full border-2 border-steel-3 border-t-cool animate-spin" />
        <span>Loading {what}…</span>
      </div>
      <div className="grid grid-cols-3 gap-3">
        <div className="skeleton h-16" />
        <div className="skeleton h-16" />
        <div className="skeleton h-16" />
      </div>
      <div className="skeleton h-28 w-full" />
    </div>
  );
}

export function Tabs<T extends string>({
  tabs,
  value,
  onChange,
}: {
  tabs: { id: T; label: string; badge?: ReactNode }[];
  value: T;
  onChange: (t: T) => void;
}) {
  return (
    <div role="tablist" className="flex gap-1 border-b border-steel-2 overflow-x-auto no-scrollbar">
      {tabs.map((t) => {
        const active = value === t.id;
        return (
          <button
            key={t.id}
            role="tab"
            aria-selected={active}
            onClick={() => onChange(t.id)}
            className={`px-3.5 py-2.5 -mb-px border-b-2 text-[13.5px] whitespace-nowrap inline-flex items-center gap-2 transition-colors ${
              active
                ? "border-heat-3 text-ink font-semibold"
                : "border-transparent text-mist hover:text-ink hover:border-steel-3"
            }`}
          >
            <span>{t.label}</span>
            {t.badge != null && (
              <span
                className={`px-1.5 py-0.5 rounded-full text-[11px] num leading-none ${
                  active ? "bg-steel-2 text-ink" : "bg-steel-2/70 text-mist"
                }`}
              >
                {t.badge}
              </span>
            )}
          </button>
        );
      })}
    </div>
  );
}
