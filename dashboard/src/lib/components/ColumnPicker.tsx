import { For, Show } from 'solid-js';
import {
  Menu,
  MenuCheckboxItem,
  MenuContent,
  MenuItemIndicator,
  MenuTrigger,
} from '@ui-sdk/solid/menu';
import type { LogColumnId } from '../types/dashboard';

export type ColumnDef = { id: LogColumnId; label: string; locked?: boolean };

/**
 * Dropdown for toggling log-table column visibility. The `query` column is
 * locked so the table always has a primary column.
 */
export default function ColumnPicker(props: {
  columns: ColumnDef[];
  visible: LogColumnId[];
  onToggle: (id: LogColumnId) => void;
}) {
  return (
    <Menu>
      <MenuTrigger class="column-trigger btn btn-secondary">
        <svg class="h-4 w-4" fill="none" viewBox="0 0 24 24" stroke="currentColor" stroke-width="1.75" aria-hidden="true">
          <path stroke-linecap="round" stroke-linejoin="round" d="M9 4.5v15m6-15v15M4.5 9h15M4.5 15h15" />
        </svg>
        Columns
        <svg class="column-chevron h-3.5 w-3.5 text-faint" fill="none" viewBox="0 0 24 24" stroke="currentColor" stroke-width="2" aria-hidden="true">
          <path stroke-linecap="round" stroke-linejoin="round" d="M19 9l-7 7-7-7" />
        </svg>
      </MenuTrigger>

      <MenuContent align="end" sideOffset={6} class="column-menu" aria-label="Toggle columns">
        <For each={props.columns}>
          {(col) => (
            <MenuCheckboxItem
              value={col.id}
              checked={props.visible.includes(col.id)}
              disabled={col.locked}
              closeOnSelect={false}
              onCheckedChange={() => props.onToggle(col.id)}
              class="column-menu-item"
            >
              <MenuItemIndicator keepMounted class="column-check">
                <svg class="h-3 w-3" fill="none" viewBox="0 0 24 24" stroke="currentColor" stroke-width="3" aria-hidden="true">
                  <path stroke-linecap="round" stroke-linejoin="round" d="M5 13l4 4L19 7" />
                </svg>
              </MenuItemIndicator>
              {col.label}
              <Show when={col.locked}>
                <span class="ml-auto text-[10px] text-faint">fixed</span>
              </Show>
            </MenuCheckboxItem>
          )}
        </For>
      </MenuContent>
    </Menu>
  );
}
