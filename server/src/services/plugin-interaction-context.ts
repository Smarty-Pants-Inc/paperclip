import { AsyncLocalStorage } from "node:async_hooks";

export interface PluginInteractionOrigin {
  companyId: string;
  agentId: string;
  runId?: string | null;
}

const origins = new AsyncLocalStorage<Readonly<PluginInteractionOrigin> | undefined>();

export function withPluginInteractionOrigin<T>(origin: PluginInteractionOrigin | undefined, fn: () => T): T {
  return origins.run(origin ? Object.freeze({ ...origin }) : undefined, fn);
}

export function currentPluginInteractionOrigin(): Readonly<PluginInteractionOrigin> | undefined {
  return origins.getStore();
}

/**
 * The signed-in person whose action (a plugin's performAction from the board) a plugin's host calls serve. Kept apart
 * from the agent origin above, whose presence other checks read as "called from an agent's run".
 */
export interface PluginActingUser {
  companyId: string;
  userId: string;
}

const actingUsers = new AsyncLocalStorage<Readonly<PluginActingUser> | undefined>();

export function withPluginActingUser<T>(user: PluginActingUser | undefined, fn: () => T): T {
  return actingUsers.run(user ? Object.freeze({ ...user }) : undefined, fn);
}

export function currentPluginActingUser(): Readonly<PluginActingUser> | undefined {
  return actingUsers.getStore();
}
