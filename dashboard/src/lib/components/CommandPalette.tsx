import { For, Show } from 'solid-js';
import {
  Command,
  CommandEmpty,
  CommandInput,
  CommandItem,
  CommandList,
} from '@ui-sdk/solid/command';
import { Dialog, DialogBackdrop, DialogContent, DialogTitle } from '@ui-sdk/solid/dialog';

export type PaletteCommand = {
  id: string;
  label: string;
  section?: string;
  hint?: string;
  run: () => void;
};

export default function CommandPalette(props: {
  open: boolean;
  onClose: () => void;
  commands: PaletteCommand[];
}) {
  function runCommand(id: string) {
    const cmd = props.commands.find((entry) => entry.id === id);
    props.onClose();
    cmd?.run();
  }

  return (
    <Dialog open={props.open} onOpenChange={(next) => !next && props.onClose()}>
      <DialogBackdrop class="palette-backdrop" />
      <DialogContent class="palette-panel" style={{ margin: '14vh auto auto' }}>
        <DialogTitle class="sr-only">Command palette</DialogTitle>
        <Command onAction={runCommand}>
          <div class="flex items-center gap-2.5 border-b border-line px-4">
            <svg class="h-4 w-4 shrink-0 text-faint" fill="none" viewBox="0 0 24 24" stroke="currentColor" stroke-width="1.75" aria-hidden="true">
              <path stroke-linecap="round" stroke-linejoin="round" d="M21 21l-4.35-4.35M11 18a7 7 0 100-14 7 7 0 000 14z" />
            </svg>
            <CommandInput
              placeholder="Jump to a view or run a command…"
              class="h-12 min-w-0 flex-1 bg-transparent text-sm text-ink placeholder:text-faint focus:outline-none"
              aria-label="Search commands"
            />
            <kbd class="kbd">esc</kbd>
          </div>

          <CommandEmpty>No matching commands</CommandEmpty>
          <CommandList class="max-h-72 overflow-y-auto p-2">
            <For each={props.commands}>
              {(cmd) => (
                <CommandItem value={cmd.id} class="palette-item">
                  <span class="truncate text-sm font-medium">{cmd.label}</span>
                  <span class="ml-auto flex shrink-0 items-center gap-2">
                    <Show when={cmd.section}>
                      <span class="text-[11px] text-faint">{cmd.section}</span>
                    </Show>
                    <Show when={cmd.hint}>
                      <kbd class="kbd">{cmd.hint}</kbd>
                    </Show>
                  </span>
                </CommandItem>
              )}
            </For>
          </CommandList>
        </Command>
      </DialogContent>
    </Dialog>
  );
}
