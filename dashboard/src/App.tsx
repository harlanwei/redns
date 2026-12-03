import { createSignal, createEffect, onSettled, untrack, flush } from 'solid-js';
import TopNav from './lib/components/TopNav';
import ToastHost from './lib/components/ToastHost';
import LogsView from './lib/components/LogsView';
import ClientsView from './lib/components/ClientsView';
import UpstreamsView from './lib/components/UpstreamsView';
import CacheView from './lib/components/CacheView';
import type { TabId } from './lib/types/dashboard';
import { route, navigate, initRouter } from './lib/utils/router';

const tabs: TabId[] = ['logs', 'clients', 'cache', 'upstreams'];

const pageMeta: Record<TabId, { title: string; description: string }> = {
  logs: {
    title: 'Queries',
    description: 'Search, inspect, and monitor resolver traffic.',
  },
  clients: {
    title: 'Clients',
    description: 'Sources ranked by query volume.',
  },
  cache: {
    title: 'Cache',
    description: 'Occupancy, hit rate, and shard balance.',
  },
  upstreams: {
    title: 'Upstreams',
    description: 'Selection, errors, and latency by server.',
  },
};

/** Two frames gives the browser a chance to paint committed data. */
function afterPaint(): Promise<void> {
  return new Promise((resolve) =>
    requestAnimationFrame(() => requestAnimationFrame(() => resolve())),
  );
}

export default function App() {
  const [displayedTab, setDisplayedTab] = createSignal<TabId>(untrack(() => route().tab));
  const [contentVisible, setContentVisible] = createSignal(false);
  const [animatedTab, setAnimatedTab] = createSignal<TabId | null>(null);
  const [pendingTab, setPendingTab] = createSignal<TabId | null>(null);
  const [readyTabs, setReadyTabs] = createSignal<Record<TabId, boolean>>({
    logs: false,
    clients: false,
    cache: false,
    upstreams: false,
  });
  let transitionId = 0;
  let revealId = 0;

  async function revealCurrentTab() {
    const tab = displayedTab();
    if (contentVisible() || pendingTab() !== null || !readyTabs()[tab]) return;

    const id = ++revealId;
    // Initial content stays completely hidden until Solid has committed its
    // loaded state and the browser has had a chance to paint it.
    await afterPaint();
    if (id === revealId && displayedTab() === tab && pendingTab() === null) {
      setContentVisible(true);
    }
  }

  function markTabReady(tab: TabId) {
    setReadyTabs((prev) => ({ ...prev, [tab]: true }));
    flush();
    void revealCurrentTab();
  }

  async function renderBeforeSwitch(tab: TabId, updateRoute: boolean) {
    if (tab === displayedTab()) return;

    const id = ++transitionId;
    setPendingTab(tab);
    while (!readyTabs()[tab]) {
      await new Promise<void>((resolve) => window.setTimeout(resolve, 16));
      if (id !== transitionId || (!updateRoute && route().tab !== tab)) return;
    }

    // Let Solid commit the loaded data, then give the browser a paint before
    // exposing the panel. The enter animation therefore never runs over a
    // skeleton or partially populated view.
    await afterPaint();
    if (id !== transitionId || (!updateRoute && route().tab !== tab)) return;

    setDisplayedTab(tab);
    // The initial panel is revealed as already-rendered content. Only later
    // tab changes get an entrance animation; animating the first paint from
    // opacity: 0 was the visible flash on the logs page.
    setAnimatedTab(contentVisible() ? tab : null);
    setContentVisible(true);
    setPendingTab(null);
    if (updateRoute) navigate({ tab });
  }

  function requestTab(tab: TabId) {
    if (tab === displayedTab()) return;
    void renderBeforeSwitch(tab, true);
  }

  createEffect(
    () => ({ routeTab: route().tab, shownTab: displayedTab() }),
    ({ routeTab, shownTab }) => {
      // Hash/back-forward navigation can target a tab without going through the
      // navigation buttons. Apply the same readiness gate in that case.
      if (routeTab === shownTab) return;
      // Run the switch outside the effect callback so its reads stay untracked
      // without tripping Solid's strict-read diagnostic.
      queueMicrotask(() => void renderBeforeSwitch(routeTab, false));
    },
  );

  onSettled(() => {
    initRouter();

    const onMove = (e: MouseEvent) => {
      const el = (e.target as Element).closest<HTMLElement>('.stat, .data-table tbody tr');
      if (!el) return;
      const rect = el.getBoundingClientRect();
      el.style.setProperty('--glow-x', `${e.clientX - rect.left}px`);
      el.style.setProperty('--glow-y', `${e.clientY - rect.top}px`);
    };
    document.addEventListener('mousemove', onMove, { passive: true });
    return () => document.removeEventListener('mousemove', onMove);
  });

  createEffect(
    () => displayedTab(),
    (tab) => {
      document.title = `${pageMeta[tab].title} · ReDNS`;
    },
  );

  return (
    <div class="min-h-dvh font-sans">
      <a
        href="#dashboard-content"
        class="sr-only focus:not-sr-only focus:fixed focus:left-4 focus:top-4 focus:z-50 focus:rounded-lg focus:border focus:border-line focus:bg-surface focus:px-4 focus:py-2 focus:text-sm focus:font-semibold focus:text-ink focus:shadow-card focus:outline-none focus:ring-2 focus:ring-accent"
      >
        Skip to dashboard content
      </a>

      <TopNav activeTab={displayedTab()} onTabChange={requestTab} />

      <main
        id="dashboard-content"
        class={["dashboard-content mx-auto w-full max-w-[1400px] px-4 py-5 sm:px-6 sm:py-6 lg:px-8", { 'content-ready': contentVisible() }]}
        aria-busy={!contentVisible() || pendingTab() !== null ? 'true' : 'false'}
      >
        <div class="tab-panels">
          {tabs.map((tab) => (
            <section
              class={[
                'tab-panel',
                {
                  'tab-panel-active': displayedTab() === tab,
                  'animate-rise': animatedTab() === tab,
                },
              ]}
              aria-hidden={displayedTab() !== tab ? 'true' : undefined}
            >
              {tab === 'logs' ? (
                <LogsView onReady={() => markTabReady('logs')} />
              ) : tab === 'clients' ? (
                <ClientsView onReady={() => markTabReady('clients')} />
              ) : tab === 'cache' ? (
                <CacheView onReady={() => markTabReady('cache')} />
              ) : (
                <UpstreamsView onReady={() => markTabReady('upstreams')} />
              )}
            </section>
          ))}
        </div>
      </main>

      <ToastHost />
    </div>
  );
}
