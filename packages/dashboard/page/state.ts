import type { DashboardAction } from '../src/action.definition.ts';
import type { ConfigResponse } from '../src/api.type.ts';

export let config: ConfigResponse = { title: 'Queues', refreshMs: 2_000, actions: [] };

export function setConfig(next: ConfigResponse): void {
  config = next;
}

export function can(action: DashboardAction): boolean {
  return config.actions.includes(action);
}
