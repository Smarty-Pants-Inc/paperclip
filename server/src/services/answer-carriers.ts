import { and, eq, or, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { issueComments } from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { REDACTED_EVENT_VALUE } from "../redaction.js";
import { LOW_TRUST_QUARANTINED_BODY } from "./source-trust.js";

const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export type AnswerCarrier = {
  commentId: string;
  itemId: string | null;
  deleted: boolean;
  masked: boolean;
  /** True when result metadata or a native reply key positively names this comment as owner. */
  recorded: boolean;
};

export type AnswerCarrierRun = {
  runId: string;
  resultJson?: unknown;
  answerCarriers?: AnswerCarrier[] | null;
  answerCarriersComplete?: boolean;
};

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown> : {};
}

/** Saved-comment ids recorded in a run's projected result metadata. */
export function resultCarrierCommentIds(resultJson: unknown): string[] {
  if (!resultJson) return [];
  const result = record(resultJson);
  const ids = new Set<string>();
  const add = (value: unknown) => {
    if (typeof value === "string" && UUID_PATTERN.test(value)) ids.add(value);
  };
  for (const key of ["presentationDecision", "presentationHeldFinal", "presentationSource", "stoppedFinalReceipt", "boardResponseReply"]) {
    add(record(result[key]).commentId);
  }
  for (const receipt of Object.values(record(result.continuousReplies))) add(record(receipt).commentId);
  return [...ids];
}

/** The native item id named by a run's native-final client request key. */
export function carrierItemId(runId: string, clientRequestId: string | null | undefined): string | null {
  const prefix = `native-final:${runId}:`;
  if (!clientRequestId?.startsWith(prefix)) return null;
  const rest = clientRequestId.slice(prefix.length);
  if (!rest) return null;
  const separator = rest.lastIndexOf(":");
  if (separator < 0) return rest;
  const suffix = rest.slice(separator + 1);
  const questionOnly = suffix === "opening" || suffix.split(",").every(id => UUID_PATTERN.test(id));
  return questionOnly ? rest.slice(0, separator) : rest;
}

type CarrierTarget = {
  issueId: string;
  runs: AnswerCarrierRun[];
};

type CarrierRow = {
  id: string;
  issueId: string;
  createdByRunId: string | null;
  derivedCreatedByRunId: string | null;
  clientRequestId: string | null;
  deleted: boolean;
  masked: boolean;
  agentComment: boolean;
};

type RunCarrierMeta = {
  runId: string;
  recordedIds: Set<string>;
  keyPrefix: string;
};

async function readCarrierRows(
  db: Pick<Db, "select">,
  companyId: string,
  targets: CarrierTarget[],
): Promise<CarrierRow[]> {
  const issueIds = [...new Set(targets.map(target => target.issueId).filter(id => UUID_PATTERN.test(id)))];
  const runIds = [...new Set(targets.flatMap(target => target.runs.map(run => run.runId)).filter(id => UUID_PATTERN.test(id)))];
  if (issueIds.length === 0 || runIds.length === 0) return [];
  const recordedIds = [...new Set(targets.flatMap(target => target.runs.flatMap(run => resultCarrierCommentIds(run.resultJson))))];
  const keyPatterns = runIds.map(runId => `native-final:${runId}:%`);
  return db.select({
    id: issueComments.id,
    issueId: issueComments.issueId,
    createdByRunId: issueComments.createdByRunId,
    derivedCreatedByRunId: issueComments.derivedCreatedByRunId,
    clientRequestId: issueComments.clientRequestId,
    deleted: sql<boolean>`${issueComments.deletedAt} is not null`,
    masked: sql<boolean>`(
      (${issueComments.sourceTrust} ->> 'preset' = ${LOW_TRUST_REVIEW_PRESET}
        and ${issueComments.sourceTrust} ->> 'disposition' = 'quarantined')
      or btrim(coalesce(${issueComments.body}, '')) = ''
      or ${issueComments.body} = ${LOW_TRUST_QUARANTINED_BODY}
      or ${issueComments.body} = ${REDACTED_EVENT_VALUE}
      or position(${REDACTED_EVENT_VALUE} in coalesce(${issueComments.body}, '')) > 0
    )`,
    agentComment: sql<boolean>`(
      ${issueComments.authorAgentId} is not null
      or ${issueComments.authorType} = 'agent'
      or ${issueComments.createdByRunId} is not null
      or ${issueComments.derivedCreatedByRunId} is not null
    )`,
  }).from(issueComments).where(and(
    eq(issueComments.companyId, companyId),
    sql`${issueComments.issueId} = any(${sql.param(issueIds)}::uuid[])`,
    or(
      recordedIds.length > 0
        ? sql`${issueComments.id} = any(${sql.param(recordedIds)}::uuid[])`
        : undefined,
      sql`${issueComments.clientRequestId} like any(${sql.param(keyPatterns)}::text[])`,
      sql`${issueComments.createdByRunId} = any(${sql.param(runIds)}::uuid[])`,
      sql`${issueComments.derivedCreatedByRunId} = any(${sql.param(runIds)}::uuid[])`,
    ),
  ));
}

function groupCarriers(
  targets: CarrierTarget[],
  rows: CarrierRow[],
): Map<string, Map<string, AnswerCarrier[]>> {
  const result = new Map<string, Map<string, AnswerCarrier[]>>();
  const rowsByIssue = new Map<string, CarrierRow[]>();
  for (const row of rows) {
    const list = rowsByIssue.get(row.issueId) ?? [];
    list.push(row);
    rowsByIssue.set(row.issueId, list);
  }
  for (const target of targets) {
    const byRunId = new Map<string, AnswerCarrier[]>();
    const metas: RunCarrierMeta[] = target.runs.map(run => ({
      runId: run.runId,
      recordedIds: new Set(resultCarrierCommentIds(run.resultJson)),
      keyPrefix: `native-final:${run.runId}:`,
    }));
    for (const meta of metas) byRunId.set(meta.runId, []);
    const byRecordedId = new Map<string, RunCarrierMeta[]>();
    const byRunIdMeta = new Map<string, RunCarrierMeta[]>();
    for (const meta of metas) {
      const runList = byRunIdMeta.get(meta.runId) ?? [];
      runList.push(meta);
      byRunIdMeta.set(meta.runId, runList);
      for (const id of meta.recordedIds) {
        const idList = byRecordedId.get(id) ?? [];
        idList.push(meta);
        byRecordedId.set(id, idList);
      }
    }
    const add = (meta: RunCarrierMeta, row: CarrierRow, itemId: string | null, recorded: boolean) => {
      const list = byRunId.get(meta.runId) ?? [];
      const existing = list.find(carrier => carrier.commentId === row.id);
      if (existing) {
        existing.deleted = existing.deleted || Boolean(row.deleted);
        existing.masked = existing.masked || Boolean(row.masked);
        existing.recorded = existing.recorded || recorded;
        if (!existing.itemId && itemId) existing.itemId = itemId;
        return;
      }
      list.push({
        commentId: row.id,
        itemId,
        deleted: Boolean(row.deleted),
        masked: Boolean(row.masked),
        recorded,
      });
      byRunId.set(meta.runId, list);
    };
    for (const row of rowsByIssue.get(target.issueId) ?? []) {
      const owners = new Set<RunCarrierMeta>();
      for (const meta of byRecordedId.get(row.id) ?? []) owners.add(meta);
      for (const meta of metas) {
        if (row.clientRequestId?.startsWith(meta.keyPrefix)) owners.add(meta);
      }
      if ((row.deleted || row.masked) && row.agentComment) {
        for (const meta of [
          ...(row.createdByRunId ? byRunIdMeta.get(row.createdByRunId) ?? [] : []),
          ...(row.derivedCreatedByRunId ? byRunIdMeta.get(row.derivedCreatedByRunId) ?? [] : []),
        ]) owners.add(meta);
      }
      for (const meta of owners) {
        const recordedOwner = meta.recordedIds.has(row.id) || Boolean(row.clientRequestId?.startsWith(meta.keyPrefix));
        if (!recordedOwner && !((row.deleted || row.masked) && row.agentComment &&
          (row.createdByRunId === meta.runId || row.derivedCreatedByRunId === meta.runId))) continue;
        add(meta, row, carrierItemId(meta.runId, row.clientRequestId), recordedOwner);
      }
    }
    result.set(target.issueId, byRunId);
  }
  return result;
}

/**
 * One bounded company+issue query for saved-reply carriers and tombstones
 * (deleted, quarantined or masked comments) of the given runs. Returns ids and
 * flags only, never bodies. Callers must fail closed when this read fails.
 */
export async function readAnswerCarriersForIssue(
  db: Pick<Db, "select">,
  companyId: string,
  issueId: string,
  runs: AnswerCarrierRun[],
): Promise<Map<string, AnswerCarrier[]>> {
  if (runs.length === 0) return new Map();
  const grouped = await readAnswerCarriersForIssues(db, companyId, [{ issueId, runs }]);
  return grouped.get(issueId) ?? new Map();
}

/** The batch form of readAnswerCarriersForIssue: still one bounded query. */
export async function readAnswerCarriersForIssues(
  db: Pick<Db, "select">,
  companyId: string,
  targets: CarrierTarget[],
): Promise<Map<string, Map<string, AnswerCarrier[]>>> {
  const nonEmpty = targets.filter(target => target.runs.length > 0);
  if (nonEmpty.length === 0) return new Map();
  const rows = await readCarrierRows(db, companyId, nonEmpty);
  return groupCarriers(nonEmpty, rows);
}

function withCarriers<T extends AnswerCarrierRun>(
  run: T,
  carriers: AnswerCarrier[] | undefined,
  complete: boolean,
): T & { answerCarriersComplete?: false } {
  // Only a failed read is marked; the thread reads the flag as `=== false`.
  return {
    ...run,
    ...(complete ? {} : { answerCarriersComplete: false as const }),
    ...(carriers && carriers.length > 0 ? { answerCarriers: carriers } : {}),
  };
}

/** Attach the one carrier/tombstone read; failure marks every run incomplete. */
export async function attachAnswerCarriersForIssue<T extends AnswerCarrierRun>(
  db: Pick<Db, "select">,
  companyId: string,
  issueId: string,
  runs: T[],
): Promise<Array<T & { answerCarriersComplete?: false }>> {
  if (runs.length === 0) return [];
  try {
    const carriersByRun = await readAnswerCarriersForIssue(db, companyId, issueId, runs);
    return runs.map(run => withCarriers(run, carriersByRun.get(run.runId), true));
  } catch {
    return runs.map(run => withCarriers(run, undefined, false));
  }
}

/** Batch form of attachAnswerCarriersForIssue, one query for all issues. */
export async function attachAnswerCarriersForIssues<T extends AnswerCarrierRun>(
  db: Pick<Db, "select">,
  companyId: string,
  runsByIssue: ReadonlyMap<string, T[]>,
): Promise<Map<string, Array<T & { answerCarriersComplete?: false }>>> {
  const targets = [...runsByIssue.entries()].map(([issueId, runs]) => ({ issueId, runs }));
  if (targets.length === 0) return new Map();
  try {
    const carriersByIssue = await readAnswerCarriersForIssues(db, companyId, targets);
    return new Map(targets.map(({ issueId, runs }) => [
      issueId,
      runs.map(run => withCarriers(run, carriersByIssue.get(issueId)?.get(run.runId), true)),
    ]));
  } catch {
    return new Map(targets.map(({ issueId, runs }) => [
      issueId,
      runs.map(run => withCarriers(run, undefined, false)),
    ]));
  }
}
