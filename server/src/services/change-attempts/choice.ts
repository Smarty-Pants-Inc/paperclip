/**
 * The retry rule's choice (#25593 page r4, rules 3 and 4; amendment of 07:08Z). Pure: it reads only the stored
 * inputs it is given, so `choice_inputs` replays to the same `choice`. Tests reach it only through the real close
 * path (Paul's rule: no direct call of the choice).
 */
export const LEVELS = ["low", "medium", "high", "xhigh", "max"] as const;
export const FAMILIES = ["anthropic", "openai", "google"] as const;

export type LadderEntry = {
  rung: number;
  provider_family: (typeof FAMILIES)[number];
  model: string;
  thinking: string;
  later_attempts_only: boolean;
  requires_concrete_finding: boolean;
  placement: string | null;
  eligible: {
    fleets: string[];
    work: string[];
    private_code: boolean | null;
    permission: string | null;
    admission: string | null;
    route_evidence: string | null;
    reviewer_approved: string | null;
  };
};

export type Ladder = {
  format: "retry-ladder/2";
  top_rung: number;
  max_workers: number;
  top_failures_to_stop: number;
  max_level: string;
  entries: LadderEntry[];
};

export type Pair = { provider: string | null; model: string | null; thinking: string | null };

export type ChoiceJob = {
  fleet: string | null;
  privateCode: boolean;
  workClass: "unknown" | string;
  concreteFindings: number;
  usedFamilies: string[];
  /** Per ladder entry, in table order: whether it meets the pinned policy's effective floors. */
  entryMeetsFloor: boolean[];
  policySha256: string;
  ladderDigest: string;
};

export type ChoiceHistory = Array<{
  n: number;
  writer: string;
  outcome: "failed" | "open" | "ending";
  pair: Pair;
  family: string | null;
  rungAtClose: number | null;
  head: string | null;
}>;

export type Choice = {
  decision: "next" | "hold" | "stop";
  reasonCode: string;
  pair: { provider_family: string; model: string; thinking: string } | null;
  rung: number | null;
  step: "step_up" | "peer" | null;
  skipped: Array<{ provider_family: string; model: string; thinking: string; rung: number; reasons: string[] }>;
  line: string;
  policySha256: string;
  ladderDigest: string;
};

const link = (value: unknown) => typeof value === "string" && /^https?:\/\/[^\s/]+\S*$/.test(value);
const short = (value: string | null | undefined, n = 12) => (value ?? "none").slice(0, n);

export function ladderEntryFor(ladder: Ladder, pair: Pair): LadderEntry | null {
  return ladder.entries.find(entry => entry.model === pair.model && entry.thinking === pair.thinking) ?? null;
}

function eligibility(ladder: Ladder, job: ChoiceJob, entry: LadderEntry, index: number, failed: LadderEntry): string[] {
  const reasons: string[] = [];
  if (entry.provider_family === "google" || !job.fleet || !entry.eligible.fleets.includes(job.fleet)) reasons.push("not_on_fleet");
  if (!link(entry.eligible.permission)) reasons.push("no_permission");
  if (!link(entry.eligible.admission)) reasons.push("not_admitted");
  if (!link(entry.eligible.route_evidence)) reasons.push("no_route_evidence");
  if (!link(entry.placement) || (failed.later_attempts_only && !link(failed.placement))) reasons.push("provisional_cell");
  if (!link(entry.eligible.reviewer_approved)) reasons.push("no_approved_reviewer");
  if (entry.requires_concrete_finding && job.concreteFindings < 1) reasons.push("no_concrete_finding");
  if (!entry.eligible.work.includes("any") && (job.workClass === "unknown" || !entry.eligible.work.includes(job.workClass)))
    reasons.push("work_class");
  if (job.privateCode && entry.eligible.private_code !== true) reasons.push("private_code");
  if (LEVELS.indexOf(entry.thinking as never) > LEVELS.indexOf(ladder.max_level as never)) reasons.push("above_cap");
  if (job.entryMeetsFloor[index] !== true) reasons.push("below_floor");
  return reasons;
}

/** f, the failed attempt, is the last history entry; it is overlaid exactly once by the caller. */
export function choose(input: { ladder: Ladder; job: ChoiceJob; history: ChoiceHistory }): Choice {
  const { ladder, job, history } = input;
  const f = history[history.length - 1]!;
  const tail = `ladder ${short(job.ladderDigest)}, policy ${short(job.policySha256)}`;
  const failedText = `${f.family ?? "unknown"} ${f.pair.model ?? "unknown"} ${f.pair.thinking ?? "unknown"} at ${short(f.head, 7)}, attempt ${f.n} of ${ladder.max_workers}`;
  const base = { policySha256: job.policySha256, ladderDigest: job.ladderDigest, pair: null, rung: null, step: null, skipped: [] };
  if (f.n >= ladder.max_workers) {
    return { ...base, decision: "stop", reasonCode: "max_workers", line: `would stop: attempt ${f.n} failed (max_workers; ${tail})` };
  }
  const failed = ladderEntryFor(ladder, f.pair);
  if (!failed) {
    return { ...base, decision: "hold", reasonCode: "failed_pair_not_on_ladder",
      line: `would hold: failed pair is not on the ladder (failed: ${failedText}; ${tail})` };
  }
  const topFailures = history.filter(attempt => attempt.outcome === "failed" && attempt.rungAtClose === ladder.top_rung).length;
  if (topFailures >= ladder.top_failures_to_stop) {
    return { ...base, decision: "stop", reasonCode: "top_failures",
      line: `would stop: ${topFailures} failed attempts at the top rung (top_failures; failed: ${failedText}; ${tail})` };
  }
  const skipped: Choice["skipped"] = [];
  const candidates: Array<{ entry: LadderEntry; index: number }> = [];
  ladder.entries.forEach((entry, index) => {
    if (entry.provider_family === failed.provider_family) return;
    if (entry.rung < failed.rung || entry.rung > ladder.top_rung) return;
    const reasons = eligibility(ladder, job, entry, index, failed);
    if (reasons.length) skipped.push({ provider_family: entry.provider_family, model: entry.model, thinking: entry.thinking,
      rung: entry.rung, reasons });
    else candidates.push({ entry, index });
  });
  const skippedText = skipped.map(item =>
    `${item.provider_family} ${item.model} ${item.thinking} r${item.rung}: ${item.reasons.join(", ")}`).join("; ");
  if (!candidates.length) {
    return { ...base, skipped, decision: "hold", reasonCode: "no_other_provider_usable",
      line: `would hold: no other provider usable at or above rung ${failed.rung} (failed: ${failedText}; skipped: ${skippedText || "none"}; ${tail})` };
  }
  const above = candidates.filter(item => item.entry.rung > failed.rung);
  const pool = above.length ? above.filter(item => item.entry.rung === Math.min(...above.map(a => a.entry.rung)))
    : candidates.filter(item => item.entry.rung === failed.rung);
  const unused = pool.filter(item => !job.usedFamilies.includes(item.entry.provider_family));
  const pick = (unused.length ? unused : pool).sort((a, b) => a.index - b.index)[0]!.entry;
  const step = pick.rung > failed.rung ? "step_up" : "peer";
  return { ...base, skipped, decision: "next", reasonCode: step, step, rung: pick.rung,
    pair: { provider_family: pick.provider_family, model: pick.model, thinking: pick.thinking },
    line: `would start: ${pick.provider_family} ${pick.model} ${pick.thinking} r${pick.rung} (${step}; failed: ${failedText}; ${tail})` };
}
