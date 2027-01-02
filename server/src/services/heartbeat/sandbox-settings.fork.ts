import { and, desc, eq } from "drizzle-orm";
import { environmentLeases, type Db } from "@paperclipai/db";
import { createEffectiveRunConfigSubcategoryFingerprints, type EffectiveRunConfigSecretManifestEntry } from "../effective-run-config-fingerprints.js";
import { ENVIRONMENT_CONFIG_KEYS_HASHED_BEFORE_POOL_EXCLUSION, sessionEnvironment } from "./session-fingerprint-inputs.js";

// Only Boat's creation settings. Never copy a provider, network, account, history store or an unknown key from a lease.
const IMAGE = ["from", "snapshot"];
const CREATION = [...IMAGE, "type", "hydrationWaitMs", "ttlSeconds", "runnerIdleTimeoutMs", "timeoutMs", "preparedInstructions", "setupScript"];

type Selection = {
  selectedEnvironmentId: string | null;
  selectedEnvironment: { id: string; driver: string; config: Record<string, unknown> } | null;
};

/** Whether the saved session ran in exactly this environment, in the form of any session writer so far. */
export function isSavedEnvironment(selection: unknown, saved: string, secretManifest?: readonly EffectiveRunConfigSecretManifestEntry[]) {
  const equal = (environment: unknown) => createEffectiveRunConfigSubcategoryFingerprints({ category: "session",
    value: { environment }, subcategories: ["environment"], secretManifest }).environment === saved;
  for (const retainConfigKeys of [undefined, ENVIRONMENT_CONFIG_KEYS_HASHED_BEFORE_POOL_EXCLUSION]) {
    for (const piReattach of [true, false]) if (equal(sessionEnvironment(selection, { piReattach, retainConfigKeys }))) return true;
  }
  return equal(selection);
}

/** A lease supplies candidate values, not authority. Replay the environment comparison of the current and previous
 * session writers, without changing what a new session saves. Prefer a match that needs no new notice. */
export function sandboxSettingsChange(selection: Selection, previous: Record<string, unknown>, saved: string,
  secretManifest?: readonly EffectiveRunConfigSecretManifestEntry[]): "image" | "settings" | null {
  const selected = selection.selectedEnvironment;
  if (!selected || selected.id !== selection.selectedEnvironmentId || selected.driver !== "sandbox" || selected.config.provider !== "boat"
    || previous.provider !== "boat") return null;
  const matches = (keys: readonly string[]) => {
    const config = { ...selected.config };
    for (const key of keys) {
      if (Object.hasOwn(previous, key)) config[key] = previous[key];
      else delete config[key];
    }
    return isSavedEnvironment({ ...selection, selectedEnvironment: { ...selected, config } }, saved, secretManifest);
  };
  if (matches([])) return null;
  if (matches(IMAGE)) return "image";
  return matches(CREATION) ? "settings" : null;
}

export async function savedSandboxChange(db: Db, input: { companyId: string; issueId: string; lastRunId: string;
  selection: Selection; saved: string; secretManifest?: readonly EffectiveRunConfigSecretManifestEntry[] }) {
  const selected = input.selection.selectedEnvironment;
  if (selected?.driver !== "sandbox" || selected.config.provider !== "boat") return null;
  const [lease] = await db.select({ metadata: environmentLeases.metadata }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.issueId, input.issueId),
    eq(environmentLeases.heartbeatRunId, input.lastRunId), eq(environmentLeases.environmentId, selected.id), eq(environmentLeases.provider, "boat"),
  )).orderBy(desc(environmentLeases.createdAt)).limit(1);
  return lease?.metadata ? sandboxSettingsChange(input.selection, lease.metadata, input.saved, input.secretManifest) : null;
}
