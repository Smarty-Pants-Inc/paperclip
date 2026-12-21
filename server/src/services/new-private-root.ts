import { SETTINGS_OPERATOR_MANAGED_ERROR_CODE } from "@paperclipai/shared";
import { forbidden } from "../errors.js";
import { getHiddenSettings } from "./settings-visibility.js";

export function newPrivateRootsDisabled(): boolean {
  return getHiddenSettings().has("tasks.privacy");
}

/**
 * With `tasks.privacy` in PAPERCLIP_HIDDEN_SETTINGS, refuse a task, project or
 * channel that would be private by its own mark. Callers let inherited privacy
 * through; standing private work keeps its readers and "Make public".
 */
export function assertNewPrivateRootAllowed(kind: "task" | "project" | "channel"): void {
  if (!newPrivateRootsDisabled()) return;
  // An uncaught host refusal must survive the plugin worker round trip as a 403, not a worker fault.
  throw Object.assign(forbidden(`Private ${kind}s are turned off by the hosting operator`, {
    code: SETTINGS_OPERATOR_MANAGED_ERROR_CODE,
  }), { hostCallPolicyRefusal: SETTINGS_OPERATOR_MANAGED_ERROR_CODE });
}
