/**
 * Module-level rolling history of headline metrics, used to draw sparklines in
 * the stat cards. Kept at module scope (not per-component) so history survives
 * tab switches and auto-refresh ticks accumulate a real trend.
 */
import { createSignal } from 'solid-js';

const MAX_POINTS = 40;

const [metricHistory, setMetricHistory] = createSignal<Record<string, number[]>>({});

export { metricHistory };

/** Append a sample to a metric's rolling history (capped at MAX_POINTS). */
export function pushMetric(key: string, value: number) {
  if (!Number.isFinite(value)) return;
  setMetricHistory((prev) => {
    const arr = prev[key] ? [...prev[key]] : [];
    arr.push(value);
    if (arr.length > MAX_POINTS) arr.shift();
    return { ...prev, [key]: arr };
  });
}
