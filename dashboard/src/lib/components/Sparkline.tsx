import { Show, createMemo, createUniqueId } from 'solid-js';

type Point = { x: number; y: number };

/**
 * Tiny dependency-free sparkline. Draws a gradient-filled area + stroke line
 * with a live dot on the most recent sample.
 */
export default function Sparkline(props: {
  values: number[];
  width?: number;
  height?: number;
  stroke?: string;
}) {
  const uid = `spark-${createUniqueId().replace(/[^a-zA-Z0-9_-]/g, '')}`;
  const PAD = 2;
  const width = () => props.width ?? 100;
  const height = () => props.height ?? 30;
  const stroke = () => props.stroke ?? 'var(--ui-accent)';

  const points = createMemo((): Point[] => {
    const values = props.values;
    if (values.length < 2) return [];
    const w = width();
    const h = height();
    const min = Math.min(...values);
    const max = Math.max(...values);
    const span = max - min || 1;
    return values.map((v, i) => {
      const x = (i / (values.length - 1)) * (w - PAD * 2) + PAD;
      const y = h - PAD - ((v - min) / span) * (h - PAD * 2);
      return { x, y };
    });
  });

  const linePath = createMemo(() =>
    points()
      .map((p, i) => `${i === 0 ? 'M' : 'L'}${p.x.toFixed(1)},${p.y.toFixed(1)}`)
      .join(' '),
  );

  const areaPath = createMemo(() => {
    const pts = points();
    if (pts.length === 0) return '';
    return `${linePath()} L${pts[pts.length - 1].x.toFixed(1)},${height()} L${pts[0].x.toFixed(1)},${height()} Z`;
  });

  const last = () => {
    const pts = points();
    return pts[pts.length - 1];
  };

  return (
    <svg width={width()} height={height()} viewBox={`0 0 ${width()} ${height()}`} class="overflow-visible" aria-hidden="true">
      <defs>
        <linearGradient id={`${uid}-g`} x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" stop-color={stroke()} stop-opacity="0.30" />
          <stop offset="100%" stop-color={stroke()} stop-opacity="0" />
        </linearGradient>
      </defs>
      <Show when={areaPath()}>
        <path d={areaPath()} fill={`url(#${uid}-g)`} />
        <path
          d={linePath()}
          fill="none"
          stroke={stroke()}
          stroke-width="1.5"
          stroke-linecap="round"
          stroke-linejoin="round"
        />
        <Show when={last()}>
          <circle cx={last().x} cy={last().y} r="2.4" fill={stroke()} class="spark-dot" />
        </Show>
      </Show>
    </svg>
  );
}
