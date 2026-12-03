import { createUniqueId } from 'solid-js';

/**
 * ReDNS mark — "resolution route": a lowercase r drawn as one query path,
 * from the root node (top of the stem) to the resolved record (end of the leg).
 */
export default function Logo(props: { size?: string }) {
  const uid = `redns-logo-${createUniqueId().replace(/[^a-zA-Z0-9_-]/g, '')}`;

  return (
    <svg class={`${props.size ?? 'h-5 w-5'} logo-draw`} viewBox="0 0 24 24" fill="none" aria-hidden="true">
      <defs>
        <linearGradient id={`${uid}-route`} gradientUnits="userSpaceOnUse" x1="12" y1="3.5" x2="12" y2="21">
          <stop offset="0" stop-color="var(--logo-route-hi)" />
          <stop offset="0.6" stop-color="var(--logo-route-mid)" />
          <stop offset="1" stop-color="var(--logo-route-lo)" />
        </linearGradient>
        <radialGradient id={`${uid}-node`} cx="0.35" cy="0.3" r="0.85">
          <stop offset="0" stop-color="var(--logo-node-hi)" />
          <stop offset="0.55" stop-color="var(--logo-node-mid)" />
          <stop offset="1" stop-color="var(--logo-node-lo)" />
        </radialGradient>
      </defs>

      <g class="logo-glow" stroke="currentColor" stroke-width="4.5" opacity="0.15" stroke-linecap="round" stroke-linejoin="round">
        <path class="logo-stem" pathLength="1" d="M8 5.5v13" />
        <path class="logo-bowl" pathLength="1" d="M8 5.5h4.5a3.25 3.25 0 0 1 0 6.5H8" />
        <path class="logo-leg" pathLength="1" d="M12.5 12l5 6.5" />
      </g>

      <g class="logo-main" stroke={`url(#${uid}-route)`} stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
        <path class="logo-stem" pathLength="1" d="M8 5.5v13" />
        <path class="logo-bowl" pathLength="1" d="M8 5.5h4.5a3.25 3.25 0 0 1 0 6.5H8" />
        <path class="logo-leg" pathLength="1" d="M12.5 12l5 6.5" />
      </g>

      <g class="logo-node">
        <circle cx="8" cy="5.5" r="2.8" fill="currentColor" opacity="0.12" />
        <circle cx="8" cy="5.5" r="1.9" fill={`url(#${uid}-node)`} />
      </g>
      <g class="logo-node logo-node-end">
        <circle class="logo-halo-end" cx="17.5" cy="18.5" r="3.3" fill="currentColor" />
        <circle cx="17.5" cy="18.5" r="2.9" fill="currentColor" opacity="0.16" />
        <circle cx="17.5" cy="18.5" r="1.9" fill={`url(#${uid}-node)`} />
      </g>
    </svg>
  );
}
