// A start that fails after a failover restore still saves the harness it
// restored: its Runner already acknowledged a reconciled event, so the saved state must move with the controller's
// cursor. That save names the failed run, which the Pi history restore binding refuses (it needs a succeeded owner).
// When this invocation opened no provider session and the saved harness still carries the restored provider session
// identity, Pi identity and Pi settle claim, its conversation is the restored one: the save is marked with the restored
// backup's manifest, and the binding names the succeeded run that backup came from. Anything else gets no marker.
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";

/** What a failover restore copied in, captured when it was verified. */
export type RestoredHarnessClaim = {
  manifestSha256: string;
  providerSessionIdentity: unknown;
  /** Pi's identity.json and pi-history-settle.json under runner/pi-sessions/<session digest>; null when absent. */
  piIdentity: Buffer | null;
  piSettlement: Buffer | null;
};

const PI_FILES = ["identity.json", "pi-history-settle.json"] as const;

function canonical(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonical).join(",")}]`;
  if (value && typeof value === "object") {
    return `{${Object.entries(value as Record<string, unknown>).sort(([a], [b]) => a.localeCompare(b))
      .map(([key, entry]) => `${JSON.stringify(key)}:${canonical(entry)}`).join(",")}}`;
  }
  return JSON.stringify(value) ?? "null";
}

const piSessionDirectory = (backupRoot: string, normalizedSessionId: string) =>
  join(backupRoot, "runner", "pi-sessions", createHash("sha256").update(normalizedSessionId).digest("hex"));

async function readOptional(path: string): Promise<Buffer | null> {
  try { return await readFile(path); }
  catch (error) { if ((error as NodeJS.ErrnoException).code === "ENOENT") return null; throw error; }
}

/** Read the Pi claim of a verified backup root (the restored one, at restore time). */
export async function restoredHarnessClaim(input: {
  backupRoot: string; manifestSha256: string; providerSessionIdentity: unknown; normalizedSessionId: string;
}): Promise<RestoredHarnessClaim> {
  const dir = piSessionDirectory(input.backupRoot, input.normalizedSessionId);
  const [piIdentity, piSettlement] = await Promise.all(PI_FILES.map(name => readOptional(join(dir, name))));
  return { manifestSha256: input.manifestSha256, providerSessionIdentity: input.providerSessionIdentity,
    piIdentity: piIdentity ?? null, piSettlement: piSettlement ?? null };
}

/**
 * The marker for a save: the restored backup's manifest, or undefined. Only when a failover restore happened, no
 * provider session opened in this invocation, and the saved provider session identity and Pi identity and settle
 * files are byte-equal to the restored ones (a Pi settle claim must exist: it is what the history restore serves).
 */
export async function restoredHarnessMarker(input: {
  restored: RestoredHarnessClaim | undefined;
  providerSessionOpened: boolean;
  savedRoot: string;
  savedProviderSessionIdentity: unknown;
  normalizedSessionId: string;
}): Promise<string | undefined> {
  const restored = input.restored;
  if (!restored || input.providerSessionOpened || !restored.piSettlement) return undefined;
  if (canonical(input.savedProviderSessionIdentity) !== canonical(restored.providerSessionIdentity)) return undefined;
  const dir = piSessionDirectory(input.savedRoot, input.normalizedSessionId);
  const [identity, settlement] = await Promise.all(PI_FILES.map(name => readOptional(join(dir, name))));
  const same = (a: Buffer | null, b: Buffer | null) => a === null ? b === null : b !== null && a.equals(b);
  return same(identity ?? null, restored.piIdentity) && same(settlement ?? null, restored.piSettlement)
    ? restored.manifestSha256 : undefined;
}
