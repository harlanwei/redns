/**
 * Cross-cutting view flags shared between the log explorer and the command
 * palette / keyboard shortcuts, so "toggle live tail" or "toggle auto-refresh"
 * can be driven from anywhere in the app.
 */
import { createSignal } from 'solid-js';

const [viewFlags, setViewFlags] = createSignal({
  autoRefresh: false,
  tailMode: false,
});

export { viewFlags, setViewFlags };
