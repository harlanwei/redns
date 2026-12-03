/**
 * Toast helpers over ui-sdk's toaster. Components call `pushToast`; the single
 * `ToastHost` near the app root renders the stack.
 */
import { toast } from '@ui-sdk/solid/toast';
import type { ToastKind } from '../types/dashboard';

export type Toast = {
  id: string;
  kind: ToastKind;
  message: string;
  actionLabel?: string;
  onAction?: () => void;
};

export function pushToast(opts: Omit<Toast, 'id'>): string {
  const options = {
    duration: opts.onAction ? 8000 : 4500,
    ...(opts.actionLabel && opts.onAction
      ? { action: { label: opts.actionLabel, onAction: opts.onAction } }
      : {}),
  };

  if (opts.kind === 'success') return toast.success(opts.message, options);
  if (opts.kind === 'danger') return toast.error(opts.message, options);
  return toast.info(opts.message, options);
}

export function dismissToast(id: string) {
  toast.dismiss(id);
}
