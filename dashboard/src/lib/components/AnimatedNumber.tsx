import { createEffect, createSignal, onSettled } from 'solid-js';

/**
 * Tweens between numeric values with an ease-out curve so stat cards count
 * up/down instead of snapping on refresh. Respects prefers-reduced-motion.
 */
export default function AnimatedNumber(props: {
  value: number;
  decimals?: number;
  duration?: number;
}) {
  const [display, setDisplay] = createSignal(0);
  let current = 0;
  let raf: number | undefined;

  const reduceMotion =
    typeof window !== 'undefined' &&
    window.matchMedia?.('(prefers-reduced-motion: reduce)').matches;

  const decimals = () => props.decimals ?? 0;

  function format(n: number): string {
    return n.toLocaleString(undefined, {
      minimumFractionDigits: decimals(),
      maximumFractionDigits: decimals(),
    });
  }

  function animateTo(target: number, durationMs: number) {
    if (reduceMotion) {
      current = target;
      setDisplay(target);
      return;
    }
    const from = current;
    if (from === target) {
      setDisplay(target);
      return;
    }
    if (raf) cancelAnimationFrame(raf);
    const start = performance.now();
    const step = (now: number) => {
      const t = Math.min(1, (now - start) / durationMs);
      const eased = 1 - Math.pow(1 - t, 3);
      current = from + (target - from) * eased;
      setDisplay(current);
      if (t < 1) raf = requestAnimationFrame(step);
    };
    raf = requestAnimationFrame(step);
  }

  createEffect(
    () => ({ value: props.value, duration: props.duration ?? 550 }),
    ({ value, duration }) => animateTo(value, duration),
  );

  onSettled(() => () => {
    if (raf) cancelAnimationFrame(raf);
  });

  return <span class="tabular-nums">{format(display())}</span>;
}
