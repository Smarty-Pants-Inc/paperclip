import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { heartbeatRunEvents, type Db } from "@paperclipai/db";
import { extractRecoveredPiReply } from "./lost-box-recovered-reply.js";

/**
 * The result a cut run had already filed (its held result): the ONE proposal the cut run's controller committed, read twice and required to be the same bytes: from the
 * journal kept in custody, and from the run's committed events in the database. Either missing, more than one, or any difference refuses (the caller then falls back to the
 * ordinary recovery). Nothing here accepts a result; it only proves which proposal was filed.
 */
export type HeldProposal = { ok: true; proposal: Record<string, unknown>; sha256: string } | { ok: false; reason: string };

const record = (value: unknown): Record<string, unknown> => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/** Canonical JSON: keys sorted at every depth, so the same proposal compares equal however it was serialized. */
export function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  if (value && typeof value === "object") return `{${Object.keys(value as object).filter(key => (value as Record<string, unknown>)[key] !== undefined).sort().map(key => `${JSON.stringify(key)}:${canonicalJson((value as Record<string, unknown>)[key])}`).join(",")}}`;
  return JSON.stringify(value) ?? "null";
}

const sha = (value: unknown) => createHash("sha256").update(canonicalJson(value)).digest("hex");

/** The proposals of `ownerRunId` among the journal's committed events (a PRP event frame: the event is the frame's payload, its body that event's payload). */
export function proposalsInJournal(journal: unknown, ownerRunId: string): Record<string, unknown>[] {
  const events = record(journal).committedEvents;
  if (!Array.isArray(events)) return [];
  return events.filter(event => record(event).eventType === "run.result.proposed").flatMap(event => {
    const prp = record(record(record(event).envelope).payload);
    return prp.runId === ownerRunId && prp.eventType === "run.result.proposed" ? [record(prp.payload)] : [];
  });
}

export function heldProposalFromJournal(journal: unknown, ownerRunId: string): HeldProposal {
  const found = proposalsInJournal(journal, ownerRunId);
  if (found.length !== 1) return { ok: false, reason: found.length === 0 ? "held_proposal_not_in_journal" : "held_proposal_not_unique_in_journal" };
  return { ok: true, proposal: found[0]!, sha256: sha(found[0]) };
}

/** The same proposal as the database holds it for the run (its committed events), required to be exactly one. */
export async function heldProposalFromRunEvents(db: Pick<Db, "select">, input: { companyId: string; runId: string }): Promise<HeldProposal> {
  const rows = await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, input.companyId),
    eq(heartbeatRunEvents.runId, input.runId), eq(heartbeatRunEvents.eventType, "run.result.proposed")));
  if (rows.length !== 1) return { ok: false, reason: rows.length === 0 ? "held_proposal_not_in_run_events" : "held_proposal_not_unique_in_run_events" };
  const body = record(record(record(rows[0]!.payload).prpEvent).payload);
  return Object.keys(body).length ? { ok: true, proposal: body, sha256: sha(body) } : { ok: false, reason: "held_proposal_unreadable_in_run_events" };
}

/** Both reads agree byte for byte (canonically), or refuse. */
export async function provenHeldProposal(db: Pick<Db, "select">, input: { companyId: string; runId: string; custodyJournal: unknown }): Promise<HeldProposal> {
  const inCustody = heldProposalFromJournal(input.custodyJournal, input.runId);
  if (!inCustody.ok) return inCustody;
  const inDatabase = await heldProposalFromRunEvents(db, input);
  if (!inDatabase.ok) return inDatabase;
  return inCustody.sha256 === inDatabase.sha256 ? inCustody : { ok: false, reason: "held_proposal_differs_between_custody_and_database" };
}

/**
 * What a held-result cut proves from its kept original, before anything is relaunched: the filed proposal (the same bytes in the kept journal and in the database) and the
 * filed reply (read from the kept Pi session file). The caller delivers only on `ok`; any refusal keeps the original and the ordinary recovery runs.
 */
export type HeldResultProof = { ok: true; proposal: Record<string, unknown>; proposalSha256: string; reply: { text: string; entryId: string; userEntryId: string; sha256: string } }
  | { ok: false; reason: string };

export async function proveHeldResult(db: Pick<Db, "select">, input: { companyId: string; ownerRunId: string; custodyDirectory: string; expectedProviderSessionId: string }): Promise<HeldResultProof> {
  let journal: unknown;
  let piBytes: Buffer;
  try {
    journal = JSON.parse(readFileSync(join(input.custodyDirectory, "control-plane-state.json"), "utf8"));
    piBytes = readFileSync(join(input.custodyDirectory, "pi-session.jsonl"));
  } catch { return { ok: false, reason: "held_result_custody_unreadable" }; }
  const proposal = await provenHeldProposal(db, { companyId: input.companyId, runId: input.ownerRunId, custodyJournal: journal });
  if (!proposal.ok) return proposal;
  const reply = extractRecoveredPiReply(piBytes, input.expectedProviderSessionId);
  if (!reply.ok) return { ok: false, reason: `held_reply_${reply.reason}` };
  return { ok: true, proposal: proposal.proposal, proposalSha256: proposal.sha256, reply: { text: reply.text, entryId: reply.entryId, userEntryId: reply.userEntryId, sha256: reply.sha256 } };
}
