import { SETTINGS_OPERATOR_MANAGED_ERROR_CODE } from "@paperclipai/shared";
import { forbidden } from "../errors.js";
import { getHiddenSettings } from "./settings-visibility.js";

const NEW_PRIVATE_ROOT_REFUSAL = Symbol.for("paperclip.newPrivateRootRefusal");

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
  const refusal = Object.assign(forbidden(`Private ${kind}s are turned off by the hosting operator`, {
    code: SETTINGS_OPERATOR_MANAGED_ERROR_CODE,
  }), { hostCallPolicyRefusal: SETTINGS_OPERATOR_MANAGED_ERROR_CODE });
  // The refused request may carry what a person wrote (a title, a description, a name, a path): its HTTP log
  // keeps the status and the route, never the request body. Not enumerable, so no copy or reply carries it.
  Object.defineProperty(refusal, NEW_PRIVATE_ROOT_REFUSAL, { value: true });
  throw refusal;
}

/** Whether an error is this key's refusal, on whichever route it reached. */
export function isNewPrivateRootRefusal(error: unknown): boolean {
  return typeof error === "object" && error !== null
    && (error as { [NEW_PRIVATE_ROOT_REFUSAL]?: unknown })[NEW_PRIVATE_ROOT_REFUSAL] === true;
}
