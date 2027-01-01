import type { Db } from "@paperclipai/db";
import { issueComments, issues, issueThreadInteractions } from "@paperclipai/db";
import { and, desc, eq, inArray, or, sql } from "drizzle-orm";
import type { RequestConfirmationPayload, RequestConfirmationResult } from "@paperclipai/shared";
import { forbidden } from "../errors.js";

export const AGENT_PROFILE_CHANGE_CONSENT_FIELDS = ["name", "role", "title", "capabilities"] as const;

type ConsumedRequestConfirmationResult = RequestConfirmationResult & {
  consumedAt?: string | null;
  consumedByRunId?: string | null;
};

export function agentInstructionsChangeTargetKey(agentId: string) {
  return `agent:${agentId}:instructions`;
}

export function agentProfileChangeTargetKey(agentId: string) {
  return `agent:${agentId}:profile`;
}

/** Canonical and legacy consent targets that deliver a peer configuration proposal. */
export function agentConfigurationChangeTargetId(key: string): string | null {
  return /^agent:([^:]+):(?:instructions|profile)$/.exec(key)?.[1]
    ?? /^reflection-coach:agent-(?:instructions|description):([^:]+)$/.exec(key)?.[1]
    ?? null;
}

export function skillChangeTargetKey(skillId: string) {
  return `skill:${skillId}`;
}

export function skillSlugChangeTargetKey(slug: string) {
  return `skill-slug:${slug}`;
}

export function skillImportChangeTargetKey(source: string) {
  return `skill-import:${source}`;
}

export function skillsScanProjectsChangeTargetKey() {
  return "skills:scan-projects";
}

/** Whether `key` names a change this gate guards: every key above, and every old name (legacyTargetKeysFor). */
function isChangeConsentTargetKey(key: string) {
  return agentConfigurationChangeTargetId(key) !== null
    || key === skillsScanProjectsChangeTargetKey()
    || ["skill:", "skill-slug:", "skill-import:", "reflection-coach:"].some((prefix) => key.startsWith(prefix));
}

/** A card that asks a person to consent to such a change: the kind and the target that `assertConsented` reads. */
export function isChangeConsentCard(card: { kind: string; payload?: unknown }) {
  if (card.kind !== "request_confirmation") return false;
  const target = (card.payload as { target?: { type?: unknown; key?: unknown } | null } | null | undefined)?.target;
  return target?.type === "custom" && typeof target.key === "string" && isChangeConsentTargetKey(target.key);
}

export function touchesAgentProfileChangeConsentFields(patchData: Record<string, unknown>) {
  return AGENT_PROFILE_CHANGE_CONSENT_FIELDS.some((key) =>
    Object.prototype.hasOwnProperty.call(patchData, key),
  );
}

function readNonEmptyString(value: unknown) {
  return typeof value === "string" && value.trim().length > 0 ? value.trim() : null;
}

function payloadHasDisplayedDiff(payload: RequestConfirmationPayload) {
  const details = readNonEmptyString(payload.detailsMarkdown);
  if (!details) return false;
  if (/```diff\b/i.test(details)) return true;
  return /(^|\n)[+-][^\n]+/.test(details);
}

function requestConfirmationResultConsumed(result: RequestConfirmationResult | null) {
  const consumed = result as ConsumedRequestConfirmationResult | null;
  return Boolean(readNonEmptyString(consumed?.consumedByRunId) || readNonEmptyString(consumed?.consumedAt));
}

function markRequestConfirmationResultConsumed(
  result: RequestConfirmationResult,
  actorRunId: string,
  consumedAt: Date,
): ConsumedRequestConfirmationResult {
  return {
    ...result,
    consumedAt: consumedAt.toISOString(),
    consumedByRunId: actorRunId,
  };
}

function legacyTargetKeysFor(targetKey: string) {
  if (targetKey.startsWith("agent:") && targetKey.endsWith(":instructions")) {
    const agentId = targetKey.slice("agent:".length, -":instructions".length);
    if (agentId) return [`reflection-coach:agent-instructions:${agentId}`];
  }
  if (targetKey.startsWith("agent:") && targetKey.endsWith(":profile")) {
    const agentId = targetKey.slice("agent:".length, -":profile".length);
    if (agentId) return [`reflection-coach:agent-description:${agentId}`];
  }
  if (targetKey.startsWith("skill:")) {
    const skillId = targetKey.slice("skill:".length);
    if (skillId) return [`reflection-coach:company-skill:${skillId}`];
  }
  if (targetKey.startsWith("skill-slug:")) {
    const slug = targetKey.slice("skill-slug:".length);
    if (slug) return [`reflection-coach:company-skill-slug:${slug}`];
  }
  if (targetKey.startsWith("skill-import:")) {
    const source = targetKey.slice("skill-import:".length);
    if (source) {
      return [
        `reflection-coach:company-skill-import:${source}`,
        `reflection-coach:company-skill-catalog:${source}`,
      ];
    }
  }
  if (targetKey === "skills:scan-projects") {
    return ["reflection-coach:company-skills:scan-projects"];
  }
  return [];
}

function expandTargetKeysForLegacyCompatibility(targetKeys: string[]) {
  const expanded = new Set<string>();
  for (const targetKey of targetKeys) {
    expanded.add(targetKey);
    for (const legacyTargetKey of legacyTargetKeysFor(targetKey)) {
      expanded.add(legacyTargetKey);
    }
  }
  return [...expanded];
}

/**
 * The cards among `rows` that the verified relay answered. For every row, marked or older, the comment that the card's
 * `result.commentId` names is read again and must pass the relay's own test (confirmation-comment-resolution.ts): a
 * user's message by the bound person (the card's addressee, else the chat's person) on the same task, written after the
 * card, not deleted, not quarantined, and written by no agent and no run. A card a person or an agent for a person
 * resolved is not a relay.
 */
async function verifiedRelayInteractionIds(
  db: Db | Parameters<Parameters<Db["transaction"]>[0]>[0],
  companyId: string,
  rows: Array<{ id: string; issueId: string; createdAt: Date; addresseeUserId: string | null; result: unknown;
    resolvedByUserId: string | null; resolvedForUserId: string | null }>,
) {
  const candidates = rows.flatMap((row) => {
    const commentId = (row.result as { commentId?: unknown } | null)?.commentId;
    return typeof commentId === "string" && commentId.length > 0 && !row.resolvedByUserId && !row.resolvedForUserId
      ? [{ ...row, commentId }] : [];
  });
  if (candidates.length === 0) return new Set<string>();
  const [comments, chats] = await Promise.all([
    db.select({
      id: issueComments.id, issueId: issueComments.issueId, authorType: issueComments.authorType,
      authorUserId: issueComments.authorUserId, authorAgentId: issueComments.authorAgentId,
      createdByRunId: issueComments.createdByRunId, deletedAt: issueComments.deletedAt,
      sourceTrust: issueComments.sourceTrust, createdAt: issueComments.createdAt,
    }).from(issueComments).where(and(eq(issueComments.companyId, companyId),
      inArray(issueComments.id, candidates.map((row) => row.commentId)))),
    db.select({ id: issues.id, conversationUserId: issues.conversationUserId }).from(issues)
      .where(and(eq(issues.companyId, companyId), inArray(issues.id, candidates.map((row) => row.issueId)))),
  ]);
  const commentById = new Map(comments.map((comment) => [comment.id, comment]));
  const chatPerson = new Map(chats.map((chat) => [chat.id, chat.conversationUserId]));
  const ids = new Set<string>();
  for (const card of candidates) {
    const comment = commentById.get(card.commentId);
    const boundUserId = card.addresseeUserId ?? chatPerson.get(card.issueId) ?? null;
    if (!comment || !boundUserId) continue;
    const quarantined = (comment.sourceTrust as { disposition?: unknown } | null)?.disposition === "quarantined";
    if (comment.issueId === card.issueId && comment.authorType === "user" && comment.authorUserId === boundUserId
      && !comment.authorAgentId && !comment.createdByRunId && !comment.deletedAt && !quarantined
      && comment.createdAt >= card.createdAt) {
      ids.add(card.id);
    }
  }
  return ids;
}

export function changeConsentGateService(db: Db | Parameters<Parameters<Db["transaction"]>[0]>[0]) {
  return {
    assertConsented: async (input: {
      companyId: string;
      actorAgentId: string | null | undefined;
      actorRunId: string | null | undefined;
      targetKeys: string[];
    }): Promise<boolean> => {
      const actorAgentId = readNonEmptyString(input.actorAgentId);
      if (!actorAgentId) return false;

      const actorRunId = readNonEmptyString(input.actorRunId);
      if (!actorRunId) {
        throw forbidden("Reflection Coach mutations require a run id", {
          code: "reflection_coach_mutation_run_id_required",
        });
      }

      const targetKeys = [...new Set(input.targetKeys.map(readNonEmptyString).filter((key): key is string => Boolean(key)))];
      if (targetKeys.length === 0) {
        throw forbidden("Reflection Coach mutation target is not gateable", {
          code: "reflection_coach_mutation_target_required",
        });
      }
      const queryTargetKeys = expandTargetKeysForLegacyCompatibility(targetKeys);

      const targetKeyPredicate = or(
        ...queryTargetKeys.map((targetKey) =>
          sql`${issueThreadInteractions.payload}->'target'->>'key' = ${targetKey}`,
        ),
      );

      const rows = await db
        .select({
          id: issueThreadInteractions.id,
          sourceRunId: issueThreadInteractions.sourceRunId,
          payload: issueThreadInteractions.payload,
          result: issueThreadInteractions.result,
          resolvedByUserId: issueThreadInteractions.resolvedByUserId,
          resolvedByAgentId: issueThreadInteractions.resolvedByAgentId,
          resolvedForUserId: issueThreadInteractions.resolvedForUserId,
          issueId: issueThreadInteractions.issueId,
          createdAt: issueThreadInteractions.createdAt,
          addresseeUserId: issueThreadInteractions.addresseeUserId,
        })
        .from(issueThreadInteractions)
        .where(and(
          eq(issueThreadInteractions.companyId, input.companyId),
          eq(issueThreadInteractions.createdByAgentId, actorAgentId),
          eq(issueThreadInteractions.kind, "request_confirmation"),
          eq(issueThreadInteractions.status, "accepted"),
          targetKeyPredicate,
        ))
        .orderBy(desc(issueThreadInteractions.resolvedAt), desc(issueThreadInteractions.createdAt))
        .limit(10);

      // Consent is a person's own answer, or the verified relay of their own reply. An acceptance by any agent, under
      // any policy (including a person's own primary agent answering for them), is not consent. This holds for
      // every row, old rows too.
      const relayedIds = await verifiedRelayInteractionIds(db, input.companyId, rows);
      const accepted = rows.find((row) => {
        const payload = row.payload as RequestConfirmationPayload;
        const result = row.result as RequestConfirmationResult | null;
        const personAnswered = Boolean(row.resolvedByUserId) && !row.resolvedByAgentId && !row.resolvedForUserId;
        if (!personAnswered && !relayedIds.has(row.id)) return false;
        return payload.target?.type === "custom"
          && queryTargetKeys.includes(payload.target.key)
          && result?.outcome === "accepted"
          && !requestConfirmationResultConsumed(result)
          && payloadHasDisplayedDiff(payload)
          && Boolean(row.sourceRunId)
          && row.sourceRunId !== actorRunId;
      });

      if (!accepted) {
        throw forbidden(
          "Reflection Coach mutations require an accepted request_confirmation with a displayed diff for this target, "
            + "created in a previous run and not already consumed.",
          {
            code: "reflection_coach_mutation_gate_required",
            targetKeys,
          },
        );
      }

      const acceptedResult = accepted.result as RequestConfirmationResult | null;
      if (!acceptedResult) {
        throw forbidden(
          "Reflection Coach mutations require an accepted request_confirmation with a displayed diff for this target, "
            + "created in a previous run and not already consumed.",
          {
            code: "reflection_coach_mutation_gate_required",
            targetKeys,
          },
        );
      }

      const now = new Date();
      const [consumed] = await db
        .update(issueThreadInteractions)
        .set({
          result: markRequestConfirmationResultConsumed(acceptedResult, actorRunId, now),
          updatedAt: now,
        })
        .where(and(
          eq(issueThreadInteractions.id, accepted.id),
          eq(issueThreadInteractions.companyId, input.companyId),
          eq(issueThreadInteractions.createdByAgentId, actorAgentId),
          eq(issueThreadInteractions.kind, "request_confirmation"),
          eq(issueThreadInteractions.status, "accepted"),
          sql`${issueThreadInteractions.result}->>'outcome' = 'accepted'`,
          sql`coalesce(${issueThreadInteractions.result}->>'consumedByRunId', ${issueThreadInteractions.result}->>'consumedAt') is null`,
        ))
        .returning({ id: issueThreadInteractions.id });

      if (!consumed) {
        throw forbidden(
          "Reflection Coach mutations require an accepted request_confirmation with a displayed diff for this target, "
            + "created in a previous run and not already consumed.",
          {
            code: "reflection_coach_mutation_gate_required",
            targetKeys,
          },
        );
      }

      return true;
    },
  };
}
