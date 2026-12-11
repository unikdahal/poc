import { useEffect, useRef, useState } from "react";
import { clearApiCache } from "./api";

export interface Loadable<T> {
  data: T | null;
  error: string | null;
  loading: boolean;
  reload: () => void;
}

/**
 * Fetch on mount and whenever `deps` change; optional polling.
 * Automatically pauses polling when the browser tab is hidden so idle tabs
 * never hammer the Ember server, and refreshes immediately when the tab returns.
 */
export function useLoad<T>(fn: () => Promise<T>, deps: unknown[], pollMs?: number, debounceMs = 0): Loadable<T> {
  const [data, setData] = useState<T | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [tick, setTick] = useState(0);
  const fnRef = useRef(fn);
  fnRef.current = fn;

  useEffect(() => {
    let live = true;
    setLoading(true);
    const load = () => {
      fnRef.current()
        .then((d) => {
          if (live) {
            setData(d);
            setError(null);
          }
        })
        .catch((e) => live && setError(String(e.message ?? e)))
        .finally(() => live && setLoading(false));
    };
    const timer = debounceMs ? window.setTimeout(load, debounceMs) : undefined;
    if (!debounceMs) load();
    return () => {
      window.clearTimeout(timer);
      live = false;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [...deps, tick, debounceMs]);

  useEffect(() => {
    if (!pollMs || loading) return;
    const t = setInterval(() => {
      if (typeof document === "undefined" || !document.hidden) {
        setTick((x) => x + 1);
      }
    }, pollMs);
    const onVis = () => {
      if (typeof document !== "undefined" && !document.hidden) {
        setTick((x) => x + 1);
      }
    };
    if (typeof document !== "undefined") {
      document.addEventListener("visibilitychange", onVis);
    }
    return () => {
      clearInterval(t);
      if (typeof document !== "undefined") {
        document.removeEventListener("visibilitychange", onVis);
      }
    };
  }, [pollMs, loading]);

  return {
    data,
    error,
    loading,
    reload: () => {
      clearApiCache();
      setTick((x) => x + 1);
    },
  };
}
