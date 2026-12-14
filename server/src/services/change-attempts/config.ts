import { createHash } from "node:crypto";
import { logger } from "../../middleware/logger.js";

/**
 * The retry rule's WATCH switch (#25765 design r3 §4.1, as amended by its final challenge).
 *
 * PAPERCLIP_RETRY_RULE_MODE: `off` (default, also unset) | `watch`. Any other value, `act` included, is `off`:
 * this build observes and writes its own record only; it starts, wakes and reassigns nobody.
 * PAPERCLIP_RETRY_RULE_REVIEWS: the required-review pin, a JSON array of
 *   {endpointId, appId, repositoryId, repository, base, ratingThreshold, privateCode}.
 * PAPERCLIP_RETRY_RULE_ROW: the writers' model-policy row (default `code-writer`).
 * PAPERCLIP_RETRY_RULE_FLEET: this fleet's name, matched against ladder eligibility.
 *
 * Read on every call, so the digest an instance compares under the epoch lock is
 * always its own current configuration.
 */
export type RetryRulePin = {
  endpointId: string;
  appId: string;
  repositoryId: string;
  repository: string;
  base: string;
  ratingThreshold: number;
  privateCode: boolean;
};

export type RetryRuleConfig = {
  mode: "off" | "watch";
  reviews: RetryRulePin[];
  row: string;
  fleet: string | null;
  policySha256: string | null;
  /** sha256 over the canonical configuration below; null when off. */
  digest: string | null;
  canonical: Record<string, unknown> | null;
  offReason: string | null;
};

export function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  if (value && typeof value === "object") {
    const record = value as Record<string, unknown>;
    return `{${Object.keys(record).sort().filter(key => record[key] !== undefined)
      .map(key => `${JSON.stringify(key)}:${canonicalJson(record[key])}`).join(",")}}`;
  }
  return JSON.stringify(value ?? null);
}

export const sha256 = (text: string) => createHash("sha256").update(text, "utf8").digest("hex");

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

function parsePin(value: unknown): RetryRulePin | null {
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const entry = value as Record<string, unknown>;
  const text = (key: string) => typeof entry[key] === "string" && (entry[key] as string).trim() !== ""
    ? (entry[key] as string).trim() : null;
  const endpointId = text("endpointId"), appId = typeof entry.appId === "number" ? String(entry.appId) : text("appId");
  const repositoryId = typeof entry.repositoryId === "number" ? String(entry.repositoryId) : text("repositoryId");
  const repository = text("repository")?.toLowerCase() ?? null, base = text("base");
  const threshold = entry.ratingThreshold;
  if (!endpointId || !UUID.test(endpointId) || !appId || !/^\d+$/.test(appId) || !repositoryId || !/^\d+$/.test(repositoryId)
    || !repository || !/^[^/\s]+\/[^/\s]+$/.test(repository) || !base
    || typeof threshold !== "number" || !Number.isInteger(threshold) || threshold < 1 || threshold > 5
    || (entry.privateCode !== undefined && typeof entry.privateCode !== "boolean")) return null;
  // A missing private flag is read as private (design r3 §4.6).
  return { endpointId: endpointId.toLowerCase(), appId, repositoryId, repository, base, ratingThreshold: threshold,
    privateCode: entry.privateCode !== false };
}

let lastLogged: string | null = null;
function logOnce(reason: string) {
  if (lastLogged === reason) return;
  lastLogged = reason;
  logger.warn({ reason }, "retry rule watch is off");
}

export function readRetryRuleConfig(env: NodeJS.ProcessEnv = process.env): RetryRuleConfig {
  const rawMode = env.PAPERCLIP_RETRY_RULE_MODE?.trim().toLowerCase() || "off";
  const row = env.PAPERCLIP_RETRY_RULE_ROW?.trim() || "code-writer";
  const fleet = env.PAPERCLIP_RETRY_RULE_FLEET?.trim() || null;
  const policySha256 = env.PAPERCLIP_MODEL_POLICY_SHA256?.trim().toLowerCase() || null;
  const off = (offReason: string | null): RetryRuleConfig => {
    if (offReason) logOnce(offReason);
    return { mode: "off", reviews: [], row, fleet, policySha256, digest: null, canonical: null, offReason };
  };
  if (rawMode === "off") return off(null);
  if (rawMode !== "watch") return off(rawMode === "act" ? "mode_act_rejected" : "mode_invalid");
  let parsed: unknown;
  try { parsed = JSON.parse(env.PAPERCLIP_RETRY_RULE_REVIEWS ?? ""); } catch { return off("reviews_invalid_json"); }
  if (!Array.isArray(parsed) || parsed.length === 0) return off("reviews_empty");
  const reviews = parsed.map(parsePin);
  if (reviews.some(entry => entry === null)) return off("reviews_invalid_entry");
  const pins = (reviews as RetryRulePin[]).sort((a, b) =>
    `${a.endpointId}:${a.repositoryId}`.localeCompare(`${b.endpointId}:${b.repositoryId}`));
  if (new Set(pins.map(pin => pin.repositoryId)).size !== pins.length) return off("reviews_duplicate_repository");
  const canonical = { mode: "watch", reviews: pins, row, fleet, policySha256 };
  lastLogged = null;
  return { mode: "watch", reviews: pins, row, fleet, policySha256, digest: sha256(canonicalJson(canonical)), canonical,
    offReason: null };
}

/** Whether this instance watches at all; PCR's hint and the capture are skipped otherwise. */
export function changeAttemptsWatching(env: NodeJS.ProcessEnv = process.env): boolean {
  return readRetryRuleConfig(env).mode === "watch";
}

export function pinForRepository(config: RetryRuleConfig, repository: string): RetryRulePin | null {
  const name = repository.toLowerCase();
  return config.reviews.find(pin => pin.repository === name) ?? null;
}

export function pinForRepositoryId(config: RetryRuleConfig, repositoryId: string): RetryRulePin | null {
  return config.reviews.find(pin => pin.repositoryId === repositoryId) ?? null;
}
