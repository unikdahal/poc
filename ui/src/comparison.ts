import { useSyncExternalStore } from "react";
import { statementPath } from "./queries";

// Keep just the two identities across filter changes and in-app navigation.
// No query text, plan data or persistent browser storage.
let selected: string[] = [];
const listeners = new Set<() => void>();
function subscribe(update: () => void) {
  listeners.add(update);
  return () => { listeners.delete(update); };
}

export function useSelection() {
  return useSyncExternalStore(subscribe, () => selected);
}

export function selectStatements(ids: string[]) {
  selected = ids.slice(0, 2);
  listeners.forEach((update) => update());
}

export function toggleStatement(id: string) {
  selectStatements(selected.includes(id) ? selected.filter((x) => x !== id) : [...selected, id]);
}

export function comparisonPath(base: string, target: string) {
  return "/compare?" + new URLSearchParams({ base, target });
}

export function parseStatement(id: string) {
  try {
    const parts = id.split("/");
    if (parts.length !== 3 || parts.some((s) => !s || s === "." || s === "..")) return null;
    const [appId, attempt, key] = parts.map(decodeURIComponent);
    const ref = { appId, attemptId: attempt === "_" ? null : attempt, key };
    return statementPath(ref) === id ? ref : null;
  } catch {
    return null;
  }
}
