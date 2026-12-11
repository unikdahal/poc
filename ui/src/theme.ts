import { useEffect, useState } from "react";

// Light, dark, or the operating system's choice. The choice is kept in this
// browser only; storage can be unavailable, so every access is guarded.
export type ThemePref = "system" | "light" | "dark";
const KEY = "ember.theme";
const media = () => window.matchMedia?.("(prefers-color-scheme: dark)");

export function themePref(): ThemePref {
  try {
    const v = localStorage.getItem(KEY);
    if (v === "light" || v === "dark") return v;
  } catch {
    /* storage unavailable */
  }
  return "system";
}

export function resolvedTheme(p: ThemePref = themePref()): "light" | "dark" {
  return p === "system" ? (media()?.matches ? "dark" : "light") : p;
}

function apply() {
  document.documentElement.dataset.theme = resolvedTheme();
  window.dispatchEvent(new Event("ember-theme"));
}

export function setThemePref(p: ThemePref) {
  try {
    if (p === "system") localStorage.removeItem(KEY);
    else localStorage.setItem(KEY, p);
  } catch {
    /* storage unavailable: applies to this page only */
  }
  apply();
}

/** Applies the stored choice now and follows the system while it is "system". */
export function initTheme() {
  apply();
  media()?.addEventListener?.("change", () => themePref() === "system" && apply());
}

/** The theme in effect; re-renders when it changes (for canvas drawing). */
export function useTheme(): "light" | "dark" {
  const [t, setT] = useState(resolvedTheme());
  useEffect(() => {
    const on = () => setT(resolvedTheme());
    window.addEventListener("ember-theme", on);
    return () => window.removeEventListener("ember-theme", on);
  }, []);
  return t;
}

/** A theme colour for canvas, which cannot use CSS variables. */
export function cssVar(name: string): string {
  return getComputedStyle(document.documentElement).getPropertyValue(name).trim() || "#888";
}
