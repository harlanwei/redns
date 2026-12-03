import { Show } from 'solid-js';
import {
  Toast,
  ToastAction,
  ToastClose,
  ToastRegion,
  ToastTitle,
} from '@ui-sdk/solid/toast';

/** Renders the global toast stack in the bottom-right corner. */
export default function ToastHost() {
  return (
    <ToastRegion
      side="bottom"
      align="end"
      maxVisible={3}
      class="toast-region"
      aria-label="Notifications"
    >
      {(data) => (
        <Toast class="toast">
          <span class="toast-icon" aria-hidden="true">
            <Show when={data.type === 'success'}>
              <svg class="h-4 w-4" fill="none" viewBox="0 0 24 24" stroke="currentColor" stroke-width="2">
                <path stroke-linecap="round" stroke-linejoin="round" d="M9 12l2 2 4-4m6 2a9 9 0 11-18 0 9 9 0 0118 0z" />
              </svg>
            </Show>
            <Show when={data.type === 'error'}>
              <svg class="h-4 w-4" fill="none" viewBox="0 0 24 24" stroke="currentColor" stroke-width="2">
                <path stroke-linecap="round" stroke-linejoin="round" d="M12 9v2m0 4h.01M5.07 19h13.86c1.54 0 2.5-1.67 1.73-3L13.73 4c-.77-1.33-2.69-1.33-3.46 0L3.34 16c-.77 1.33.19 3 1.73 3z" />
              </svg>
            </Show>
            <Show when={data.type !== 'success' && data.type !== 'error'}>
              <svg class="h-4 w-4" fill="none" viewBox="0 0 24 24" stroke="currentColor" stroke-width="2">
                <path stroke-linecap="round" stroke-linejoin="round" d="M13 16h-1v-4h-1m1-4h.01M21 12a9 9 0 11-18 0 9 9 0 0118 0z" />
              </svg>
            </Show>
          </span>

          <ToastTitle class="toast-title" />
          <ToastAction class="toast-action" />
          <ToastClose class="toast-close" aria-label="Dismiss">
            <svg class="h-3.5 w-3.5" fill="none" viewBox="0 0 24 24" stroke="currentColor" stroke-width="2">
              <path stroke-linecap="round" stroke-linejoin="round" d="M6 18L18 6M6 6l12 12" />
            </svg>
          </ToastClose>
        </Toast>
      )}
    </ToastRegion>
  );
}
