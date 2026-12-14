import { loadModelPolicyWithSource, modelPolicyMeetsFloor, type ModelPolicy } from "../model-policy.js";
import { canonicalJson, sha256 } from "./config.js";
import { FAMILIES, LEVELS, type Ladder, type LadderEntry } from "./choice.js";

/**
 * The retry ladder, projected from the same digest-verified bytes admission reads, without changing admission:
 * `retry_ladder` lives inside the policy row, so the table's own digest covers it. Its limits are checked against
 * the page, not only its shape: at most four workers, at most two failures at the top, never above xhigh
 * (r4 rules 3 and 4); an OpenAI cell writes later attempts only, bounded by a concrete finding (amendment 07:08Z).
 */
export type LadderRead =
  | { status: "ok"; ladder: Ladder; ladderDigest: string; policySha256: string; policy: ModelPolicy }
  | { status: "hold"; reasonCode: "no_policy" | "ladder_unverified" | "no_ladder" | "ladder_invalid"; policySha256: string | null;
      detail: string };

const isText = (value: unknown): value is string => typeof value === "string" && value.trim() !== "";
const linkOrNull = (value: unknown) => value === null || value === undefined || isText(value);

function validEntry(value: unknown, ladder: Record<string, unknown>): value is LadderEntry {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const entry = value as Record<string, unknown>;
  const eligible = entry.eligible as Record<string, unknown> | undefined;
  if (!Number.isInteger(entry.rung) || (entry.rung as number) < 1 || (entry.rung as number) > (ladder.top_rung as number)) return false;
  if (!FAMILIES.includes(entry.provider_family as never) || !isText(entry.model) || !LEVELS.includes(entry.thinking as never)) return false;
  if (typeof entry.later_attempts_only !== "boolean" || typeof entry.requires_concrete_finding !== "boolean") return false;
  if (!linkOrNull(entry.placement) || !eligible || typeof eligible !== "object") return false;
  if (!Array.isArray(eligible.fleets) || !eligible.fleets.every(isText) || !Array.isArray(eligible.work) || !eligible.work.every(isText)) return false;
  if (eligible.private_code !== null && eligible.private_code !== undefined && typeof eligible.private_code !== "boolean") return false;
  if (!["permission", "admission", "route_evidence", "reviewer_approved"].every(key => linkOrNull(eligible[key]))) return false;
  if (entry.provider_family === "openai" && (entry.later_attempts_only !== true || entry.requires_concrete_finding !== true)) return false;
  return true;
}

function normalize(entry: LadderEntry): LadderEntry {
  const eligible = entry.eligible;
  return { rung: entry.rung, provider_family: entry.provider_family, model: entry.model, thinking: entry.thinking,
    later_attempts_only: entry.later_attempts_only, requires_concrete_finding: entry.requires_concrete_finding,
    placement: entry.placement ?? null, eligible: { fleets: eligible.fleets, work: eligible.work,
      private_code: eligible.private_code ?? null, permission: eligible.permission ?? null, admission: eligible.admission ?? null,
      route_evidence: eligible.route_evidence ?? null, reviewer_approved: eligible.reviewer_approved ?? null } };
}

export function readLadder(input: { row: string; pinnedPolicySha256: string | null; env?: NodeJS.ProcessEnv }): LadderRead {
  let loaded: ReturnType<typeof loadModelPolicyWithSource>;
  try { loaded = loadModelPolicyWithSource(input.env); } catch (error) {
    return { status: "hold", reasonCode: "ladder_unverified", policySha256: input.pinnedPolicySha256,
      detail: error instanceof Error ? error.message : String(error) };
  }
  if (!loaded) return { status: "hold", reasonCode: "no_policy", policySha256: null, detail: "no model policy is configured" };
  const policySha256 = loaded.policy.sha256.toLowerCase();
  if (input.pinnedPolicySha256 !== policySha256) {
    return { status: "hold", reasonCode: "ladder_unverified", policySha256,
      detail: `the policy on disk is ${policySha256}, not the epoch's ${input.pinnedPolicySha256}` };
  }
  const row = (loaded.raw.rows as Array<Record<string, unknown>>).find(entry => entry.class === input.row);
  const ladder = row?.retry_ladder as Record<string, unknown> | undefined;
  if (!ladder) return { status: "hold", reasonCode: "no_ladder", policySha256, detail: `row ${input.row} has no retry_ladder` };
  const valid = ladder.format === "retry-ladder/2"
    && Number.isInteger(ladder.top_rung) && (ladder.top_rung as number) >= 1
    && Number.isInteger(ladder.max_workers) && (ladder.max_workers as number) >= 1 && (ladder.max_workers as number) <= 4
    && Number.isInteger(ladder.top_failures_to_stop) && (ladder.top_failures_to_stop as number) >= 1
    && (ladder.top_failures_to_stop as number) <= 2
    && LEVELS.includes(ladder.max_level as never) && LEVELS.indexOf(ladder.max_level as never) <= LEVELS.indexOf("xhigh")
    && Array.isArray(ladder.entries) && ladder.entries.length > 0
    && ladder.entries.every(entry => validEntry(entry, ladder))
    && new Set((ladder.entries as LadderEntry[]).map(entry => `${entry.model}\u0000${entry.thinking}`)).size === ladder.entries.length;
  if (!valid) return { status: "hold", reasonCode: "ladder_invalid", policySha256, detail: `row ${input.row} has an invalid retry_ladder` };
  const projected: Ladder = { format: "retry-ladder/2", top_rung: ladder.top_rung as number, max_workers: ladder.max_workers as number,
    top_failures_to_stop: ladder.top_failures_to_stop as number, max_level: ladder.max_level as string,
    entries: (ladder.entries as LadderEntry[]).map(normalize) };
  return { status: "ok", ladder: projected, ladderDigest: sha256(canonicalJson(ladder)), policySha256, policy: loaded.policy };
}

export function entryFloors(read: Extract<LadderRead, { status: "ok" }>): boolean[] {
  return read.ladder.entries.map(entry => modelPolicyMeetsFloor(read.policy, entry.model, entry.thinking));
}
