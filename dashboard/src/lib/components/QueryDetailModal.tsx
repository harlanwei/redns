import { For, Show, createEffect, createSignal } from 'solid-js';
import { Dialog, DialogBackdrop, DialogClose, DialogContent, DialogTitle } from '@ui-sdk/solid/dialog';
import type { DnsLogEntry } from '../types/dashboard';
import { formatProtocol, formatPathStep, formatUpstream, parseAnswer } from '../utils/dashboard';

type GeoInfo = {
  city: string | null;
  asn: string | null;
  isp: string | null;
  proxy: boolean | null;
  hosting: boolean | null;
};

type GeoMap = Record<string, GeoInfo>;

function hasGeo(geo: GeoInfo | undefined): boolean {
  return !!geo && !!(geo.city || geo.asn || geo.isp || geo.proxy || geo.hosting);
}

function GeoBadges(props: { geo: GeoInfo | undefined }) {
  return (
    <Show when={hasGeo(props.geo)}>
      <div class="mt-1.5 flex flex-wrap gap-1.5">
        <Show when={props.geo?.city}>
          <span class="chip chip-info">{props.geo?.city}</span>
        </Show>
        <Show when={props.geo?.asn}>
          <span class="chip chip-neutral">{props.geo?.asn}</span>
        </Show>
        <Show when={props.geo?.isp}>
          <span class="chip chip-info">{props.geo?.isp}</span>
        </Show>
        <Show when={props.geo?.proxy}>
          <span class="chip chip-danger">Proxy</span>
        </Show>
        <Show when={props.geo?.hosting}>
          <span class="chip chip-warn">Hosting</span>
        </Show>
      </div>
    </Show>
  );
}

export default function QueryDetailModal(props: {
  log: DnsLogEntry | null;
  onClose: () => void;
}) {
  const [geoipData, setGeoipData] = createSignal<GeoMap>({});

  createEffect(
    () => props.log,
    (log) => {
      if (!log) {
        setGeoipData({});
        return;
      }
      setGeoipData({});
      const ipsToFetch = new Set<string>();
      if (log.client_ip) ipsToFetch.add(log.client_ip);
      for (const row of log.result_rows || []) {
        const parsed = parseAnswer(row);
        if (parsed.type === 'A' || parsed.type === 'AAAA') {
          ipsToFetch.add(parsed.value);
        }
      }
      for (const ip of ipsToFetch) {
        fetch(`/api/geoip?ip=${encodeURIComponent(ip)}`)
          .then((res) => res.json())
          .then((data: GeoInfo) => {
            setGeoipData((prev) => ({ ...prev, [ip]: data }));
          })
          .catch((err) => console.error('Failed to fetch geoip for', ip, err));
      }
    },
  );

  return (
    <Dialog
      open={!!props.log}
      onOpenChange={(next) => {
        if (!next) props.onClose();
      }}
    >
      <DialogBackdrop class="dialog-backdrop" />
      <DialogContent class="query-dialog">
        <Show when={props.log}>
          {(log) => (
            <>
              <div class="flex items-start justify-between gap-3 border-b border-line px-4 py-4 sm:px-5">
                <div class="min-w-0">
                  <div class="flex flex-wrap items-center gap-2">
                    <span class="chip chip-accent font-mono">{log().qtype}</span>
                    <span class="chip {log().rcode?.toLowerCase() === 'noerror' ? 'chip-success' : 'chip-danger'}">{log().rcode}</span>
                  </div>
                  <DialogTitle class="mt-2 break-all text-base font-semibold tracking-tight text-ink sm:text-lg">
                    {log().qname}
                  </DialogTitle>
                </div>
                <DialogClose class="btn btn-ghost !px-2" aria-label="Close">
                  <svg class="h-5 w-5" fill="none" viewBox="0 0 24 24" stroke="currentColor" stroke-width="1.75">
                    <path stroke-linecap="round" stroke-linejoin="round" d="M6 18L18 6M6 6l12 12" />
                  </svg>
                </DialogClose>
              </div>

              <div class="query-dialog-body overflow-y-auto px-4 py-4 sm:px-5">
                <dl class="grid grid-cols-1 gap-3 text-sm sm:grid-cols-2">
                  <div class="rounded-lg bg-panel/70 px-3 py-2.5">
                    <dt class="text-xs text-muted">Time</dt>
                    <dd class="mt-0.5 font-medium text-ink">{new Date(log().ts_unix_ms).toLocaleString()}</dd>
                  </div>
                  <div class="rounded-lg bg-panel/70 px-3 py-2.5">
                    <dt class="text-xs text-muted">Latency</dt>
                    <dd class="mt-0.5 font-mono font-medium text-ink tabular-nums">
                      {log().latency_ms}<span class="ml-0.5 text-xs font-normal text-faint">ms</span>
                    </dd>
                  </div>
                  <div class="rounded-lg bg-panel/70 px-3 py-2.5 sm:col-span-2">
                    <dt class="text-xs text-muted">Client</dt>
                    <dd class="mt-0.5 font-medium text-ink">
                      {log().client_ip}
                      <span class="text-xs font-normal text-faint">({formatProtocol(log().protocol || '')})</span>
                    </dd>
                    <GeoBadges geo={geoipData()[log().client_ip || '']} />
                  </div>
                  <Show when={(log().upstreams?.length ?? 0) > 0}>
                    <div class="rounded-lg bg-panel/70 px-3 py-2.5 sm:col-span-2">
                      <dt class="text-xs text-muted">Upstream</dt>
                      <dd class="mt-1.5 flex flex-wrap gap-1.5">
                        <For each={log().upstreams ?? []}>
                          {(upstream) => (
                            <Show
                              when={upstream === '__C__'}
                              fallback={<span class="chip chip-neutral">{formatUpstream(upstream)}</span>}
                            >
                              <span class="chip chip-info">System Cache</span>
                            </Show>
                          )}
                        </For>
                      </dd>
                    </div>
                  </Show>
                  <Show when={(log().path?.length ?? 0) > 0}>
                    <div class="rounded-lg bg-panel/70 px-3 py-2.5 sm:col-span-2">
                      <dt class="text-xs text-muted">Path</dt>
                      <dd class="mt-1.5 flex flex-wrap items-center gap-1.5">
                        <For each={log().path ?? []}>
                          {(step, i) => (
                            <span class="inline-flex items-center gap-1.5">
                              <Show when={i() > 0}>
                                <span class="text-xs text-faint" aria-hidden="true">→</span>
                              </Show>
                              <span class="chip {step.failed ? 'chip-danger' : 'chip-neutral'}" title={step.failed ? 'Failed here' : undefined}>
                                {formatPathStep(step.label)}
                                <Show when={step.failed}>
                                  <span aria-hidden="true">✗</span>
                                </Show>
                              </span>
                            </span>
                          )}
                        </For>
                      </dd>
                    </div>
                  </Show>
                  <Show when={log().result}>
                    <div class="rounded-lg bg-panel/70 px-3 py-2.5 sm:col-span-2">
                      <dt class="text-xs text-muted">Error</dt>
                      <dd class="mt-0.5 break-words font-mono text-sm text-danger-text">{log().result}</dd>
                    </div>
                  </Show>
                </dl>

                <div class="mt-4 rounded-lg border border-line">
                  <table class="data-table">
                    <colgroup>
                      <col class="w-[4.5rem]" />
                      <col />
                      <col class="w-[4.5rem]" />
                    </colgroup>
                    <thead>
                      <tr>
                        <th scope="col">Type</th>
                        <th scope="col">Value</th>
                        <th scope="col" class="!text-right">TTL</th>
                      </tr>
                    </thead>
                    <tbody>
                      <For each={log().result_rows || []}>
                        {(row) => {
                          const parsed = parseAnswer(row);
                          return (
                            <tr>
                              <td class="text-sm font-medium text-muted">{parsed.type}</td>
                              <td class="font-mono text-sm text-ink" title={parsed.value}>
                                <span class="cell-clip">{parsed.value}</span>
                                <GeoBadges geo={geoipData()[parsed.value]} />
                              </td>
                              <td class="text-right text-sm font-medium text-muted tabular-nums">
                                <Show when={parsed.ttl !== undefined} fallback={<span class="text-faint">—</span>}>
                                  {parsed.ttl}<span class="ml-0.5 text-xs text-faint">s</span>
                                </Show>
                              </td>
                            </tr>
                          );
                        }}
                      </For>
                      <Show when={(log().result_rows || []).length === 0}>
                        <tr>
                          <td colspan="3" class="!overflow-visible !whitespace-normal py-8 text-center text-sm text-faint">
                            No answers recorded
                          </td>
                        </tr>
                      </Show>
                    </tbody>
                  </table>
                </div>
              </div>

              <div class="border-t border-line px-4 py-3 sm:px-5 sm:text-right">
                <DialogClose class="btn btn-secondary w-full sm:w-auto">Close</DialogClose>
              </div>
            </>
          )}
        </Show>
      </DialogContent>
    </Dialog>
  );
}
