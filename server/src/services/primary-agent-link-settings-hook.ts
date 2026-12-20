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

/**
 * Called after that transaction commits, only when a switch really changed (saving the value it already has calls
 * neither hook), so the links can say `hello` again once contact is allowed.
 */
export type PrimaryAgentLinkSettingsAfterCommitHook = (db: Db, change: { kind: "kill_switch" | "links_enabled"; on: boolean }) => Promise<void>;

let afterCommitHook: PrimaryAgentLinkSettingsAfterCommitHook | null = null;

export function setPrimaryAgentLinkSettingsAfterCommitHook(next: PrimaryAgentLinkSettingsAfterCommitHook | null) {
  afterCommitHook = next;
}

export function primaryAgentLinkSettingsAfterCommitHook(): PrimaryAgentLinkSettingsAfterCommitHook | null {
  return afterCommitHook;
}
