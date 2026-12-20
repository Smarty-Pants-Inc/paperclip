import type { Db } from "@paperclipai/db";

/**
 * Called inside the instance settings transaction when a switch for links between a person's primary agents
 * changes (the kill switch `primaryAgentLinksStopped`, the guard `enablePrimaryAgentLinks`), so the links' stop
 * history, their waiting work and their audit change with the setting, or not at all. This module has no imports
 * of its own, so both sides can load it in any order.
 */
export type PrimaryAgentLinkSettingsSwitchHook = (tx: Db, change: { kind: "kill_switch" | "links_enabled"; on: boolean }) => Promise<void>;

let hook: PrimaryAgentLinkSettingsSwitchHook | null = null;

export function setPrimaryAgentLinkSettingsSwitchHook(next: PrimaryAgentLinkSettingsSwitchHook | null) {
  hook = next;
}

export function primaryAgentLinkSettingsSwitchHook(): PrimaryAgentLinkSettingsSwitchHook | null {
  return hook;
}
