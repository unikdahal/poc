import { useEffect, useRef, useState, type ComponentProps } from "react";

type Props = Omit<ComponentProps<"input">, "onChange" | "value" | "defaultValue"> & {
  value: string;
  onCommit: (text: string) => void;
  onPendingChange?: (pending: boolean) => void;
  remote?: boolean;
};

/** Keep keystrokes inside the input. Only a settled search should re-render
 * a large table, update history, or start an API request. */
export function SearchInput({ value, onCommit, onPendingChange, remote, onKeyDown, ...props }: Props) {
  const [draft, setDraft] = useState(value);
  const [composing, setComposing] = useState(false);
  const pending = draft !== value;
  const commit = useRef(onCommit);
  commit.current = onCommit;

  useEffect(() => setDraft(value), [value]);
  useEffect(() => {
    if (!pending) return;
    onPendingChange?.(true);
    return () => onPendingChange?.(false);
  }, [pending, onPendingChange]);
  useEffect(() => {
    if (!pending || composing) return;
    const timer = window.setTimeout(() => commit.current(draft), remote ? 1200 : 350);
    return () => window.clearTimeout(timer);
  }, [draft, pending, composing, remote]);

  return (
    <input
      {...props}
      value={draft}
      onChange={(e) => setDraft(e.target.value)}
      onCompositionStart={() => setComposing(true)}
      onCompositionEnd={(e) => { setDraft(e.currentTarget.value); setComposing(false); }}
      onKeyDown={(e) => {
        if (composing || e.nativeEvent.isComposing) return;
        if (pending && e.key === "Enter") {
          e.preventDefault();
          onCommit(draft);
          return;
        }
        onKeyDown?.(e);
      }}
    />
  );
}
