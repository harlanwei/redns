/**
 * Global theme state for the dashboard.
 *
 * A module-level Solid signal: any component that imports `theme` reacts to
 * changes.
 */
import { createSignal } from "solid-js";

export type Theme = "light" | "dark";

const STORAGE_KEY = "redns-theme";

function readStoredTheme(): Theme {
  if (typeof localStorage !== "undefined") {
    const saved = localStorage.getItem(STORAGE_KEY);
    if (saved === "light" || saved === "dark") return saved;
  }
  if (typeof window !== "undefined" && window.matchMedia) {
    return window.matchMedia("(prefers-color-scheme: dark)").matches
      ? "dark"
      : "light";
  }
  return "light";
}

function applyTheme(value: Theme) {
  if (typeof document === "undefined") return;
  const root = document.documentElement;
  root.classList.toggle("dark", value === "dark");
  root.style.colorScheme = value;
}

const [theme, setTheme] = createSignal<Theme>("light");

export { theme };

let initialized = false;

/** Applies the persisted/preferred theme. Safe to call multiple times. */
export function initTheme() {
  if (initialized) return;
  initialized = true;
  const value = readStoredTheme();
  setTheme(value);
  applyTheme(value);
  if (typeof document !== "undefined") {
    document.documentElement.classList.add("ready");
  }
}

/** Toggles between light and dark, persisting the choice. */
export function toggleTheme() {
  const value = theme() === "dark" ? "light" : "dark";
  setTheme(value);
  applyTheme(value);
  if (typeof localStorage !== "undefined") {
    try {
      localStorage.setItem(STORAGE_KEY, value);
    } catch {
      /* ignore storage failures (private mode, etc.) */
    }
  }
}
