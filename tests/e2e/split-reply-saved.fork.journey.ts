import { randomUUID } from "node:crypto";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { test, expect } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";
import { nativeSha256 } from "../../server/src/services/native-runtime/canonical";

// Fork spec. A saved chat turn whose reply is split into two final answers by a
// reasoning row must keep both answers readable after save and on a cold open.
// Real server, real browser and the real thread; the saved transcript is seeded
// into the throwaway database as the runner would have stored it.
test.setTimeout(120_000);

const SCROLLER = '[data-testid="task-chat-scroller"]';
const MASKED_COMMENT_BODY = "[Quarantined low-trust output omitted from higher-trust agent context. A trusted reviewer can inspect and promote a sanitized artifact.]";

async function screenshot(page: { screenshot: (options: { path: string; fullPage: boolean }) => Promise<unknown> }, name: string) {
  const dir = process.env.PAPERCLIP_E2E_EVIDENCE_DIR;
  if (!dir) return;
  fs.mkdirSync(dir, { recursive: true });
  const prefix = process.env.PAPERCLIP_E2E_EVIDENCE_PREFIX ?? "run";
  await page.screenshot({ path: path.join(dir, `${prefix}-${name}.png`), fullPage: true });
}

function database() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  return postgres(config.database.connectionString, { max: 1 });
}

// Added fork cases use their own prefix base so the 30 existing "Agent Chat"
// prefixes stay within the 32-character chat-bootstrap prefix limit.
async function setupDistinct(request: Parameters<typeof setup>[0]) {
  const company = await json(await request.post("/api/companies", {
    data: { name: `Split Reply ${Date.now()} ${randomUUID()}` },
  }));
  const agent = await json(await request.post(`/api/companies/${company.id}/agents`, {
    data: {
      name: "Split Alpha",
      adapterType: "process",
      adapterConfig: {
        command: process.execPath,
        args: [path.resolve("tests/e2e/fixtures/agent-chat.mjs")],
        graceSec: 1,
      },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    },
  }));
  const chatPath = `/api/companies/${company.id}/chats/${agent.id}`;
  return {
    company, agents: [agent], agent, chatPath,
    route: `/${company.issuePrefix}/chats/${agent.id}`,
    restore: async () => {
      const runs = await json(await request.get(`/api/companies/${company.id}/live-runs`));
      for (const run of runs) await json(await request.post(`/api/heartbeat-runs/${run.id}/cancel`));
    },
  };
}

async function settleSeededRun(runId: string | undefined) {
  if (!runId) return;
  const sql = database();
  try {
    await sql`update heartbeat_runs set status = 'succeeded', finished_at = now() where id = ${runId}`;
  } finally {
    await sql.end();
  }
}

/**
 * A real database failure of the carrier read of one task only: issue_comments
 * becomes a simple view over the renamed table, so the server and other tests
 * still insert, update and read comments through it. Its row check raises only
 * when the carrier query (recognised by its btrim/derived_created_by_run_id/
 * source_trust/like any text in current_query()) reads a comment of this task.
 * The check is costed last, so a query filtered to another task never reaches
 * it on this task's rows, and tests running alongside are not affected.
 * Returns the restore step; the caller must call it in finally.
 */
async function failCarrierRead(sql: ReturnType<typeof database>, issueId: string) {
  if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(issueId)) throw new Error("a task id is required");
  await sql.unsafe(`
    alter table issue_comments rename to issue_comments_carrier_fault_base;
    create function issue_comments_carrier_fault_check(row_issue_id uuid) returns boolean
    language plpgsql cost 10000 as $$
    begin
      if row_issue_id = '${issueId}'::uuid
        and position('btrim' in current_query()) > 0
        and position('derived_created_by_run_id' in current_query()) > 0
        and position('source_trust' in current_query()) > 0
        and position('like any' in current_query()) > 0 then
        raise exception 'simulated carrier read failure';
      end if;
      return true;
    end $$;
    create view issue_comments as select * from issue_comments_carrier_fault_base
      where issue_comments_carrier_fault_check(issue_id);
  `);
  let restored = false;
  return async () => {
    if (restored) return;
    restored = true;
    await sql.unsafe(`
      drop view if exists issue_comments;
      drop function if exists issue_comments_carrier_fault_check(uuid);
      alter table issue_comments_carrier_fault_base rename to issue_comments;
    `);
  };
}

async function seedSplitTurn(
  request: Parameters<typeof setup>[0],
  f: Awaited<ReturnType<typeof setup>>,
  input: {
    first: string;
    second: string;
    savedBody: string;
    secondSavedBody?: string;
    reusedBoth?: boolean;
    heldReuse?: boolean;
    heldFinalRecorded?: boolean;
    heldSourceEventIds?: readonly number[];
    reuseDecisionSource?: boolean;
    deletedSaved?: boolean;
    deletedUnkeyedReuse?: boolean;
    maskedUnkeyedReuse?: boolean;
    maskedSaved?: boolean;
    redactedSavedBody?: boolean;
    separateUnkeyedPair?: boolean;
    deletedByNonAuthor?: boolean;
    deletedLegacySteered?: boolean;
    savedReceipt?: boolean;
    savedClientRequestId?: boolean;
    savedBeforeSteer?: boolean;
    note?: string;
    notes?: readonly string[];
    ordinaryTask?: boolean;
    steer?: { body: string };
    secondSteer?: { body: string };
    third?: string;
    recordedDeletedSaved?: boolean;
    secondBeforeSteerRead?: boolean;
    unrecordedSavedReply?: boolean;
    liveTail?: boolean;
    onSeed?: (ids: { runId: string; savedCommentId: string; issueId: string; steerCommentId?: string; secondSteerCommentId?: string }) => void;
  },
) {
  const chat = input.ordinaryTask
    ? await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: {
        title: `Split reply task ${Date.now()}`,
      } }))
    : await json(await request.post(f.chatPath));
  const route = input.ordinaryTask ? `/${f.company.issuePrefix}/issues/${chat.identifier}` : f.route;
  const sql = database();
  try {
    const userId = "local-board";
    const runId = randomUUID();
    const sessionId = randomUUID();
    const turnId = randomUUID();
    const openingId = randomUUID();
    const savedCommentId = randomUUID();
    const savedCommentKey = input.savedClientRequestId ? `native-final:${runId}:${turnId}:answer-2` : null;
    const secondSavedCommentId = randomUUID();
    const steerCommentId = input.steer ? randomUUID() : undefined;
    const secondSteerCommentId = input.secondSteer ? randomUUID() : undefined;
    const now = Date.now();
    const steerAt = new Date(now - (input.secondBeforeSteerRead ? 37_000 : 35_000));
    const secondSteerAt = new Date(now - 32_500);
    const startedAt = new Date(now - 50_000);
    const finishedAt = new Date(now - 10_000);
    const savedAt = input.separateUnkeyedPair
      ? new Date(now - 25_000)
      : input.savedBeforeSteer
        ? new Date(now - 37_500)
        : input.secondBeforeSteerRead
          ? new Date(now - 35_000)
          : new Date(now - 12_000);
    const generation = chat.conversationSessionGeneration ?? 1;

    await sql`update agents set adapter_type = 'paperclip_runner' where id = ${f.agent.id}`;
    await sql`insert into issue_comments
      (id, company_id, issue_id, author_user_id, author_type, body, conversation_session_generation, created_at, updated_at)
      values (${openingId}, ${f.company.id}, ${chat.id}, ${userId}, 'user',
        ${"Please answer in two parts."}, ${generation}, ${new Date(now - 60_000)}, ${new Date(now - 60_000)})`;
    for (const [commentId, body, at] of [
      ...(steerCommentId && input.steer ? [[steerCommentId, input.steer.body, steerAt] as const] : []),
      ...(secondSteerCommentId && input.secondSteer ? [[secondSteerCommentId, input.secondSteer.body, secondSteerAt] as const] : []),
    ]) {
      await sql`insert into issue_comments
        (id, company_id, issue_id, author_user_id, author_type, body, conversation_session_generation, created_at, updated_at)
        values (${commentId}, ${f.company.id}, ${chat.id}, ${userId}, 'user',
          ${body}, ${generation}, ${at}, ${at})`;
    }

    const events: Array<{ seq: number; type: string; itemId: string | null; payload: Record<string, unknown> }> = [
      { seq: 1, type: "turn.started", itemId: null, payload: {} },
      { seq: 2, type: "item.completed", itemId: `${turnId}:answer-1`, payload: { kind: "agentMessage", channel: "final", text: input.first } },
      { seq: 3, type: "item.completed", itemId: `${turnId}:reasoning-1`, payload: { kind: "reasoning", channel: "summary", text: "Checking the two parts of the reply." } },
    ];
    let nextSeq = 4;
    const pushSteer = (commentId: string, body: string) => {
      events.push(
        { seq: nextSeq++, type: "item.completed", itemId: `${turnId}:steer:${commentId}`, payload: { kind: "steeringacknowledgement" } },
        { seq: nextSeq++, type: "item.completed", itemId: `${turnId}:input:${commentId}`, payload: { kind: "userMessage", text: body } },
      );
    };
    if (input.steer && steerCommentId && !input.secondBeforeSteerRead) {
      pushSteer(steerCommentId, input.steer.body);
    }
    const secondSeq = nextSeq++;
    events.push({ seq: secondSeq, type: "item.completed", itemId: `${turnId}:answer-2`, payload: { kind: "agentMessage", channel: "final", text: input.second } });
    if (input.steer && steerCommentId && input.secondBeforeSteerRead) {
      pushSteer(steerCommentId, input.steer.body);
    }
    if (input.secondSteer && secondSteerCommentId) {
      pushSteer(secondSteerCommentId, input.secondSteer.body);
    }
    if (input.third) {
      events.push({ seq: nextSeq++, type: "item.completed", itemId: `${turnId}:answer-3`, payload: { kind: "agentMessage", channel: "final", text: input.third } });
    }
    const resultJson = input.unrecordedSavedReply ? {} : (input.deletedUnkeyedReuse || input.maskedUnkeyedReuse) ? {
      // An older unkeyed reused answer whose comment the person deleted, with no
      // recorded source event for it; another note of the same run stays.
      presentationDecision: {
        schema: "paperclip.run_presentation_decision.v1",
        chosenSource: "existing_issue_comment",
        commentAction: "reuse",
        reasonCodes: ["explicit_non_progress_comment_precedence", "run_comment_holds_final_answer"],
        commentId: savedCommentId,
      },
    } : input.separateUnkeyedPair ? {
      presentationDecision: {
        schema: "paperclip.run_presentation_decision.v1",
        chosenSource: "final_agent_message",
        commentAction: "create",
        reasonCodes: ["final_agent_message", "resolved_response_materialized"],
        commentId: secondSavedCommentId,
        sourceEventId: `${runId}:${secondSeq}`,
      },
    } : input.reusedBoth ? {
      // Both answers were reused into longer saved comments, with no source recorded for either.
      presentationDecision: {
        schema: "paperclip.run_presentation_decision.v1",
        chosenSource: "existing_issue_comment",
        commentAction: "reuse",
        reasonCodes: ["explicit_non_progress_comment_precedence", "run_comment_holds_final_answer"],
        commentId: secondSavedCommentId,
      },
    } : input.heldReuse ? (() => {
      const heldSeqs = input.heldSourceEventIds ?? [secondSeq];
      return {
        presentationDecision: {
          schema: "paperclip.run_presentation_decision.v1",
          chosenSource: "existing_issue_comment",
          commentAction: "reuse",
          reasonCodes: ["explicit_non_progress_comment_precedence", "run_comment_holds_final_answer"],
          commentId: savedCommentId,
          // A real reused reply also records the decision's own final source before
          // the held list; the resolver records both on the same run.
          ...(input.reuseDecisionSource ? { sourceEventId: `${runId}:${secondSeq}` } : {}),
        },
        ...(input.heldFinalRecorded === false
          ? {} : { presentationHeldFinal: {
              commentId: savedCommentId,
              sourceEventId: `${runId}:${heldSeqs[heldSeqs.length - 1]}`,
              ...(heldSeqs.length > 1 ? { sourceEventIds: heldSeqs.map(seq => `${runId}:${seq}`) } : {}),
            } }),
      };
    })()
    : input.deletedSaved && !input.recordedDeletedSaved ? {
      // An older stored split-reply run whose answer receipt survives in the
      // reply map, with no presentation decision recorded for the deleted reply.
      ...(input.savedReceipt === false
        ? {} : { continuousReplies: {
            [`${input.deletedLegacySteered ? `native-final:${runId}:` : ""}${turnId}:answer-2`]: { commentId: savedCommentId },
          } }),
    } : {
      presentationDecision: {
        schema: "paperclip.run_presentation_decision.v1",
        chosenSource: "final_agent_message",
        commentAction: "create",
        reasonCodes: ["final_agent_message", "resolved_response_materialized"],
        commentId: savedCommentId,
        sourceEventId: `${runId}:${secondSeq}`,
      },
    };
    await sql`insert into heartbeat_runs
      (id, company_id, agent_id, scope_kind, issue_id, native_issue_id, invocation_source, status,
       responsible_user_id, started_at, finished_at, runtime_mode, native_session_id,
       context_snapshot, result_json, created_at, updated_at)
      values (${runId}, ${f.company.id}, ${f.agent.id}, 'issue', ${chat.id}, ${chat.id}, 'on_demand',
        ${input.liveTail ? "running" : "succeeded"},
        ${userId}, ${startedAt}, ${input.liveTail ? null : finishedAt}, 'native', ${sessionId},
        ${sql.json({ issueId: chat.id, conversationSessionGeneration: generation, wakeCommentId: openingId, wakeReason: "issue_commented" })},
        ${sql.json(resultJson)}, ${startedAt}, ${finishedAt})`;

    for (const event of events) {
      const item = event.itemId ? {
        id: event.itemId,
        type: event.payload.kind,
        status: "completed",
        ...(event.payload.channel ? { channel: event.payload.channel } : {}),
      } : undefined;
      const prpEvent = {
        schema: "paperclip.prp.event.v1",
        schemaVersion: 1,
        eventType: event.type,
        sourceKind: "runner",
        sourceEventId: `${runId}:${event.seq}`,
        runId,
        normalizedSessionId: sessionId,
        turnId,
        ...(event.itemId ? { itemId: event.itemId } : {}),
        emittedAt: new Date(now - 40_000 + event.seq * 1000).toISOString(),
        payload: { ...event.payload, ...(item ? { item } : {}) },
      };
      await sql`insert into heartbeat_run_events
        (company_id, run_id, agent_id, seq, event_type, stream, level, source_event_id,
         protocol_schema_version, payload, created_at)
        values (${f.company.id}, ${runId}, ${f.agent.id}, ${event.seq}, ${event.type}, 'system', 'info',
          ${`${runId}:${event.seq}`}, 1, ${sql.json({ prpEvent })}, ${new Date(now - 40_000 + event.seq * 1000)})`;
    }

    await sql`insert into issue_comments
      (id, company_id, issue_id, author_agent_id, author_type, created_by_run_id, body, client_request_id,
       conversation_session_generation, created_at, updated_at, deleted_at)
      values (${savedCommentId}, ${f.company.id}, ${chat.id}, ${f.agent.id}, 'agent', ${runId},
        ${input.deletedSaved || input.deletedUnkeyedReuse || input.separateUnkeyedPair ? ""
          : input.maskedUnkeyedReuse || input.redactedSavedBody ? MASKED_COMMENT_BODY : input.savedBody}, ${savedCommentKey},
        ${generation}, ${savedAt}, ${savedAt}, ${input.deletedSaved || input.deletedUnkeyedReuse || input.separateUnkeyedPair
          ? new Date(now - (input.separateUnkeyedPair ? 22_000 : 9_000)) : null})`;
    if (input.deletedByNonAuthor) {
      await sql`update issue_comments set deleted_by_type = 'user', deleted_by_user_id = 'another-board-member'
        where id = ${savedCommentId}`;
    }
    if (input.deletedSaved && input.recordedDeletedSaved) {
      await sql`update issue_comments set deleted_by_type = 'agent', deleted_by_agent_id = ${f.agent.id}
        where id = ${savedCommentId}`;
    }
    if (input.maskedUnkeyedReuse || input.maskedSaved) {
      await sql`update issue_comments set source_trust = ${sql.json({
        preset: "low_trust_review",
        disposition: "quarantined",
        sourceIssueId: chat.id,
        sourceRunId: runId,
        sourceAgentId: f.agent.id,
      })} where id = ${savedCommentId}`;
    }
    if (input.secondSavedBody) {
      const secondSavedAt = new Date(now - (input.separateUnkeyedPair ? 8_000 : 11_000));
      await sql`insert into issue_comments
        (id, company_id, issue_id, author_agent_id, author_type, created_by_run_id, body,
         conversation_session_generation, created_at, updated_at)
        values (${secondSavedCommentId}, ${f.company.id}, ${chat.id}, ${f.agent.id}, 'agent', ${runId},
          ${input.secondSavedBody}, ${generation}, ${secondSavedAt}, ${secondSavedAt})`;
    }
    const notes = input.note ? [input.note] : [];
    for (const [index, note] of [...notes, ...(input.notes ?? [])].entries()) {
      const at = new Date(now - (input.separateUnkeyedPair ? 21_000 : 11_000) + index * 500);
      await sql`insert into issue_comments
        (id, company_id, issue_id, author_agent_id, author_type, created_by_run_id, body,
         conversation_session_generation, created_at, updated_at)
        values (${randomUUID()}, ${f.company.id}, ${chat.id}, ${f.agent.id}, 'agent', ${runId}, ${note},
          ${generation}, ${at}, ${at})`;
    }
    for (const [commentId, at] of [
      ...(steerCommentId ? [[steerCommentId, steerAt] as const] : []),
      ...(secondSteerCommentId ? [[secondSteerCommentId, secondSteerAt] as const] : []),
    ]) {
      await sql`insert into activity_log
        (id, company_id, actor_type, actor_id, action, entity_type, entity_id, run_id, details, created_at)
        values (${randomUUID()}, ${f.company.id}, 'user', ${userId}, 'issue.queued_comment_steered', 'issue',
          ${chat.id}, ${runId}, ${sql.json({ commentId, targetRunId: runId })}, ${at})`;
    }
    if (input.ordinaryTask) {
      await sql`update issues set status = 'in_review', assignee_agent_id = ${f.agent.id}, updated_at = ${finishedAt} where id = ${chat.id}`;
    } else {
      await sql`update issues set updated_at = ${finishedAt} where id = ${chat.id}`;
    }
    input.onSeed?.({ runId, savedCommentId, issueId: chat.id,
      ...(steerCommentId ? { steerCommentId } : {}),
      ...(secondSteerCommentId ? { secondSteerCommentId } : {}) });
  } finally {
    await sql.end();
  }
  return route;
}

/**
 * Finishes a real ordinary-task native run through the server's own finalizer.
 * Nothing about the presentation decision or held finals is seeded: the run's
 * completed events, one existing unkeyed agent comment and the steering receipt
 * are the only inputs, and finalizeNativeRun chooses and records the reuse.
 */
async function finishRealReusedOrdinarySplitTurn(
  request: Parameters<typeof setup>[0],
  f: Awaited<ReturnType<typeof setup>>,
  input: {
    first: string;
    second: string;
    savedBody: string;
    steer: string;
    savedBeforeSteer?: boolean;
  },
) {
  const chat = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: {
    title: `Real reused split reply ${Date.now()}`,
  } }));
  const route = `/${f.company.issuePrefix}/issues/${chat.identifier}`;
  const sql = database();
  const runId = randomUUID();
  const sessionId = randomUUID();
  const turnId = randomUUID();
  const openingId = randomUUID();
  const steerCommentId = randomUUID();
  const savedCommentId = randomUUID();
  const contractId = randomUUID();
  const resultId = randomUUID();
  const now = Date.now();
  const base = now - 40_000;
  try {
    const generation = chat.conversationSessionGeneration ?? 1;
    await sql`update agents set adapter_type = 'paperclip_runner' where id = ${f.agent.id}`;
    await sql`insert into issue_comments
      (id, company_id, issue_id, author_user_id, author_type, body, conversation_session_generation, created_at, updated_at)
      values (${openingId}, ${f.company.id}, ${chat.id}, 'local-board', 'user',
        ${"Please check the build."}, ${generation}, ${new Date(now - 60_000)}, ${new Date(now - 60_000)})`;
    const steerSentAt = new Date(now - 36_500);
    await sql`insert into issue_comments
      (id, company_id, issue_id, author_user_id, author_type, body, conversation_session_generation, created_at, updated_at)
      values (${steerCommentId}, ${f.company.id}, ${chat.id}, 'local-board', 'user',
        ${input.steer}, ${generation}, ${steerSentAt}, ${steerSentAt})`;
    const resultJson = {
      issueId: chat.id,
      conversationSessionGeneration: generation,
      wakeCommentId: openingId,
      wakeReason: "issue_commented",
      queuedSteeringAcknowledgements: {
        [steerCommentId]: {
          status: "acknowledged", turnId, afterEventSeq: 4,
          acknowledgedAt: new Date(base + 4000).toISOString(),
        },
      },
    };
    await sql`insert into heartbeat_runs
      (id, company_id, agent_id, scope_kind, issue_id, native_issue_id, invocation_source, status,
       responsible_user_id, started_at, finished_at, runtime_mode, native_session_id,
       context_snapshot, result_json, created_at, updated_at)
      values (${runId}, ${f.company.id}, ${f.agent.id}, 'issue', ${chat.id}, ${chat.id}, 'on_demand', 'succeeded',
        'local-board', ${new Date(base)}, ${new Date(now - 10_000)}, 'native', ${sessionId},
        ${sql.json({ issueId: chat.id, conversationSessionGeneration: generation, wakeCommentId: openingId, wakeReason: "issue_commented" })},
        ${sql.json(resultJson)}, ${new Date(base)}, ${new Date(now - 10_000)})`;
    const events: Array<{ seq: number; type: string; itemId: string | null; payload: Record<string, unknown> }> = [
      { seq: 1, type: "turn.started", itemId: null, payload: {} },
      { seq: 2, type: "item.completed", itemId: `${turnId}:answer-1`, payload: { kind: "agentMessage", channel: "final", text: input.first } },
      { seq: 3, type: "item.completed", itemId: `${turnId}:reasoning-1`, payload: { kind: "reasoning", channel: "summary", text: "Checking the build result." } },
      { seq: 4, type: "item.completed", itemId: `${turnId}:steer:${steerCommentId}`, payload: { kind: "steeringacknowledgement" } },
      { seq: 5, type: "item.completed", itemId: `${turnId}:input:${steerCommentId}`, payload: { kind: "userMessage", text: input.steer } },
      { seq: 6, type: "item.completed", itemId: `${turnId}:answer-2`, payload: { kind: "agentMessage", channel: "final", text: input.second } },
    ];
    for (const event of events) {
      const item = event.itemId ? {
        id: event.itemId,
        type: event.payload.kind,
        status: "completed",
        ...(event.payload.channel ? { channel: event.payload.channel } : {}),
      } : undefined;
      const prpEvent = {
        schema: "paperclip.prp.event.v1",
        schemaVersion: 1,
        eventType: event.type,
        sourceKind: "runner",
        sourceEventId: `${runId}:${event.seq}`,
        runId,
        normalizedSessionId: sessionId,
        turnId,
        ...(event.itemId ? { itemId: event.itemId } : {}),
        emittedAt: new Date(base + event.seq * 1000).toISOString(),
        payload: { ...event.payload, ...(item ? { item } : {}) },
      };
      await sql`insert into heartbeat_run_events
        (company_id, run_id, agent_id, seq, event_type, stream, level, source_event_id,
         protocol_schema_version, payload, created_at)
        values (${f.company.id}, ${runId}, ${f.agent.id}, ${event.seq}, ${event.type}, 'system', 'info',
          ${`${runId}:${event.seq}`}, 1, ${sql.json({ prpEvent })}, ${new Date(base + event.seq * 1000)})`;
    }
    const savedAt = new Date(now - (input.savedBeforeSteer ? 37_500 : 34_500));
    await sql`insert into issue_comments
      (id, company_id, issue_id, author_agent_id, author_type, created_by_run_id, body,
       conversation_session_generation, created_at, updated_at)
      values (${savedCommentId}, ${f.company.id}, ${chat.id}, ${f.agent.id}, 'agent', ${runId},
        ${input.savedBody}, ${generation}, ${savedAt}, ${savedAt})`;
    await sql`insert into activity_log
      (id, company_id, actor_type, actor_id, action, entity_type, entity_id, run_id, details, created_at)
      values (${randomUUID()}, ${f.company.id}, 'user', 'local-board', 'issue.queued_comment_steered', 'issue',
        ${chat.id}, ${runId}, ${sql.json({ commentId: steerCommentId, targetRunId: runId })}, ${steerSentAt})`;
    const result = {
      schema: "paperclip.run_result.v1",
      reportedWorkDisposition: "done",
      summary: input.second,
      completionClaim: { contractRevision: "test", objectiveSatisfied: true, criteria: [], remainingWork: [] },
      evidence: [], verification: [], attentionRequests: [], artifacts: [],
    };
    const terminal = {
      schema: "paperclip.prp.terminal.v1",
      runTerminalState: "succeeded",
      turnTerminalState: "completed",
      reportedWorkDisposition: "done",
    };
    await sql`insert into completion_contracts
      (id, company_id, issue_id, revision, schema_version, policy_version, risk,
       completion_authority, incomplete_criteria_policy, contract_json, canonical_sha256,
       created_by_actor_type, created_by_actor_id)
      values (${contractId}, ${f.company.id}, ${chat.id}, 1,
        'paperclip.completion-contract.v1', 'test', 'standard',
        'server_arbiter', 'preserve_non_terminal', ${sql.json({ revision: "test", criteria: [] })},
        ${randomUUID()}, 'system', 'test')`;
    await sql`update heartbeat_runs set completion_contract_id = ${contractId} where id = ${runId}`;
    const canonical = await nativeSha256({ result, terminal, turnId });
    const fingerprint = await nativeSha256({ runId, completionContractSha256: null, canonicalSha256: `sha256:${canonical}` });
    await sql`insert into native_run_results
      (id, company_id, issue_id, run_id, completion_contract_id, turn_id, server_fingerprint,
       canonical_sha256, schema_status, result_json, created_at)
      values (${resultId}, ${f.company.id}, ${chat.id}, ${runId}, ${contractId}, ${turnId},
        ${`sha256:${fingerprint}`}, ${`sha256:${canonical}`}, 'accepted',
        ${sql.json({ result, terminal })}, ${new Date(now - 5_000)})`;
    await sql`insert into native_run_finalizations (company_id, issue_id, run_id, phase, result_id)
      values (${f.company.id}, ${chat.id}, ${runId}, 'observed', ${resultId})`;
    await sql`update issues set status = 'in_progress', assignee_agent_id = ${f.agent.id},
      execution_run_id = ${runId}, checkout_run_id = ${runId}, updated_at = ${new Date(now - 10_000)}
      where id = ${chat.id}`;
  } finally {
    await sql.end();
  }
  // Run the real server finalizer against the same throwaway database.
  const finalizeScript = `
    import { readFileSync } from "node:fs";
    async function main() {
      const { createDb } = await import("./packages/db/src/client.js");
      const { finalizeNativeRun, recoverCommittedNativeChatResponse } = await import("./server/src/services/native-runtime/native-run-finalizer.js");
      const config = JSON.parse(readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG, "utf8"));
      const db = createDb(config.database.connectionString);
      await finalizeNativeRun({ db, runId: process.env.E2E_FINALIZE_RUN_ID, workspaceFinalizeStatus: "succeeded" });
      await recoverCommittedNativeChatResponse(db, {
        companyId: process.env.E2E_COMPANY_ID,
        issueId: process.env.E2E_ISSUE_ID,
        runId: process.env.E2E_FINALIZE_RUN_ID,
      });
      process.exit(0);
    }
    main().catch((error) => { console.error(error); process.exit(1); });
  `;
  execFileSync(process.execPath, [path.resolve("cli/node_modules/tsx/dist/cli.mjs"), "-e", finalizeScript], {
    cwd: process.cwd(),
    env: { ...process.env, E2E_FINALIZE_RUN_ID: runId, E2E_COMPANY_ID: f.company.id, E2E_ISSUE_ID: chat.id },
    timeout: 60_000,
    stdio: "pipe",
  });
  return { route, runId, savedCommentId, steerCommentId };
}

test("a saved reply split by a reasoning row keeps both answer parts visible on a cold open", async ({ page, request }) => {
  const f = await setup(request);
  const first = "The garden beds need full sun in the morning.";
  const second = "I would start the tomatoes indoors in mid-March.";
  try {
    await seedSplitTurn(request, f, { first, second, savedBody: second });
    await page.goto(f.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(second, { exact: false })).toBeVisible({ timeout: 30_000 });
    const firstPart = scroller.getByText(first, { exact: false });
    await expect(firstPart, "the earlier answer part stays visible after the turn is saved").toBeVisible({ timeout: 10_000 });
    await expect(firstPart.locator('xpath=ancestor::*[@data-work-disclosure]')).toHaveCount(0);
    await expect(scroller.getByText(second, { exact: false })).toHaveCount(1);
    const text = await scroller.innerText();
    expect(text.indexOf(first), "the earlier answer is drawn before the saved answer").toBeLessThan(text.indexOf(second));
  } finally {
    await f.restore();
  }
});

test("a saved answer whose comment wording changed is paired with its final by recorded source", async ({ page, request }) => {
  const f = await setup(request);
  const first = "First part: the soil is ready.";
  const finalText = "Second part: the billing contact is Dana at dana@example.test.";
  const savedBody = "Second part: the billing contact is masked for this reader.";
  try {
    await seedSplitTurn(request, f, { first, second: finalText, savedBody });
    await page.goto(f.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    const savedReply = scroller.getByText(savedBody, { exact: false });
    await expect(savedReply).toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }), "the run's transcript has hydrated").toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(finalText, { exact: false })).toHaveCount(0);
    const firstPart = scroller.getByText(first, { exact: false });
    await expect(firstPart).toBeVisible({ timeout: 10_000 });
    await expect(firstPart.locator('xpath=ancestor::*[@data-work-disclosure]')).toHaveCount(0);
  } finally {
    await f.restore();
  }
});

test("a reused saved comment is paired with the final it holds by its recorded held final", async ({ page, request }) => {
  const f = await setup(request);
  const first = "First part: the beds are watered.";
  const second = "Second part: the seeds arrive on Monday.";
  const savedBody = `Here is the answer:\n\n${second}`;
  try {
    await seedSplitTurn(request, f, { first, second, savedBody, heldReuse: true });
    await page.goto(f.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(savedBody, { exact: false })).toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(second, { exact: true })).toHaveCount(1);
    const firstPart = scroller.getByText(first, { exact: false });
    await expect(firstPart).toBeVisible({ timeout: 10_000 });
    await expect(firstPart.locator('xpath=ancestor::*[@data-work-disclosure]')).toHaveCount(0);
  } finally {
    await f.restore();
  }
});

test("a deleted saved answer stays hidden when an earlier answer loads the run", async ({ page, request }) => {
  const f = await setup(request);
  const first = "First part: the beds are watered.";
  const second = "Second part: the seeds arrive on Monday.";
  const note = "Note: I checked the greenhouse while answering.";
  try {
    await seedSplitTurn(request, f, { first, second, savedBody: second, deletedSaved: true, note });
    await page.goto(f.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    const firstPart = scroller.getByText(first, { exact: false });
    await expect(firstPart, "the earlier answer stays visible").toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(note, { exact: false })).toBeVisible({ timeout: 10_000 });
    await expect(scroller.getByText(second, { exact: false }),
      "the deleted saved answer is not drawn again from the transcript").toHaveCount(0, { timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("a reused longer saved comment with no recorded source still carries its final once", async ({ page, request }) => {
  const f = await setup(request);
  const first = "First part: the beds are watered.";
  const second = "Second part: the seeds arrive on Monday.";
  const savedBody = `Here is the answer:\n\n${second}`;
  try {
    await seedSplitTurn(request, f, { first, second, savedBody, heldReuse: true, heldFinalRecorded: false });
    await page.goto(f.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(savedBody, { exact: false })).toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(first, { exact: false }), "the earlier answer stays visible").toBeVisible({ timeout: 10_000 });
    await expect(scroller.getByText(second, { exact: false }),
      "the reused answer is drawn once, not also as a separate native final").toHaveCount(1, { timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("two answers each reused into longer saved comments with no recorded source show once each", async ({ page, request }) => {
  const f = await setup(request);
  const first = "First part: the beds are watered.";
  const second = "Second part: the seeds arrive on Monday.";
  const firstSavedBody = `Here is the first answer:\n\n${first}\n\nLet me know if you need more.`;
  const secondSavedBody = `Here is the second answer:\n\n${second}\n\nThat should cover it.`;
  try {
    await seedSplitTurn(request, f, { first, second, savedBody: firstSavedBody, secondSavedBody, reusedBoth: true });
    await page.goto(f.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(firstSavedBody, { exact: false })).toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(secondSavedBody, { exact: false })).toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(first, { exact: false }),
      "the first reused answer is drawn once").toHaveCount(1, { timeout: 10_000 });
    await expect(scroller.getByText(second, { exact: false }),
      "the second reused answer is drawn once").toHaveCount(1, { timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("a deleted unkeyed reused answer stays hidden while another note of its run stays", async ({ page, request }) => {
  const f = await setup(request);
  const first = "First part: the beds are watered.";
  const second = "Second part: the seeds arrive on Monday.";
  const note = "Note: I checked the greenhouse while answering.";
  const reasoning = "Checking the two parts of the reply.";
  try {
    await seedSplitTurn(request, f, { first, second, savedBody: second, deletedUnkeyedReuse: true, note });
    await page.goto(f.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(note, { exact: false })).toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(reasoning, { exact: false })).toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(second, { exact: false }),
      "the deleted unkeyed reused answer is not drawn again from the transcript").toHaveCount(0, { timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("a recorded deleted answer stays hidden when later notes push it out of the task comment window", async ({ page, request }) => {
  const f = await setup(request);
  const first = "First part: the beds are watered.";
  const second = "Second part: the seeds arrive on Monday.";
  const notes = [
    "Note one: the greenhouse door was open.",
    "Note two: the watering timer ran twice.",
    "Note three: the seed tray is labelled.",
    "Note four: the potting bench is clear.",
  ];
  try {
    const route = await seedSplitTurn(request, f, { first, second, savedBody: second, deletedSaved: true, notes, ordinaryTask: true });
    await page.goto(route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(notes[3]!, { exact: false })).toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }))
      .toBeVisible({ timeout: 30_000 });
    const firstPart = scroller.getByText(first, { exact: false });
    await expect(firstPart, "the earlier answer stays visible").toBeVisible({ timeout: 10_000 });
    await expect(scroller.getByText(second, { exact: false }),
      "the deleted recorded answer is not drawn again from the transcript").toHaveCount(0, { timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("one reused comment holding both split answers keeps each answer once", async ({ page, request }) => {
  const f = await setup(request);
  const first = "First part: the beds are watered.";
  const second = "Second part: the seeds arrive on Monday.";
  const savedBody = `${first}\n\n${second}`;
  const reasoning = "Checking the two parts of the reply.";
  try {
    await seedSplitTurn(request, f, { first, second, savedBody, heldReuse: true });
    await page.goto(f.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller.getByText(savedBody, { exact: false })).toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(reasoning, { exact: false })).toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(first, { exact: false }),
      "the first answer in the reused comment is drawn once").toHaveCount(1, { timeout: 10_000 });
    await expect(scroller.getByText(second, { exact: false }),
      "the second answer in the reused comment is drawn once").toHaveCount(1, { timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("a live row just before a deleted reply past the conversation window still loads", async ({ page, request }) => {
  const f = await setup(request);
  const first = "First part: the beds are watered.";
  const second = "Second part: the seeds arrive on Monday.";
  const notes = Array.from({ length: 21 }, (_, index) => `Live row ${index + 1}: the greenhouse tray is labelled.`);
  try {
    await seedSplitTurn(request, f, { first, second, savedBody: second, deletedSaved: true, notes });
    await page.goto(f.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(notes[20]!, { exact: false })).toBeVisible({ timeout: 30_000 });
    await scroller.hover();
    for (let step = 0; step < 30; step++) {
      const before = await scroller.evaluate((el) => el.scrollTop);
      if (before <= 192) break;
      await page.mouse.wheel(0, -1000);
      await expect.poll(
        () => scroller.evaluate((el, previous) => el.scrollTop <= 192 || el.scrollTop < previous, before),
        { message: "the scroller moves toward the earlier rows", timeout: 10_000 },
      ).toBe(true);
    }
    await expect(scroller.getByText(notes[0]!, { exact: false }), "the live row just past the window loads").toBeVisible({ timeout: 15_000 });
  } finally {
    await f.restore();
  }
});

test("ten later notes do not bring a deleted legacy-keyed answer back", async ({ page, request }) => {
  const f = await setup(request);
  const first = "First part: the beds are watered.";
  const second = "Second part: the seeds arrive on Monday.";
  const notes = Array.from({ length: 10 }, (_, index) => `Note ${index + 1}: the greenhouse door was open.`);
  try {
    const route = await seedSplitTurn(request, f, { first, second, savedBody: second, deletedSaved: true, savedReceipt: false, savedClientRequestId: true, notes, ordinaryTask: true });
    await page.goto(route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(notes[9]!, { exact: false })).toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(first, { exact: false }), "the earlier answer stays visible").toBeVisible({ timeout: 10_000 });
    await expect(scroller.getByText(second, { exact: false }),
      "the deleted legacy-keyed answer is not drawn again from the transcript").toHaveCount(0, { timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("a deleted combined reply holding both answers stays gone after reload and does not redraw the earlier answer", async ({ page, request }) => {
  const f = await setup(request);
  const first = "First part: the beds are watered.";
  const second = "Second part: the seeds arrive on Monday.";
  const savedBody = `${first}\n\n${second}`;
  const note = "Note: I checked the greenhouse while answering.";
  try {
    await seedSplitTurn(request, f, {
      first, second, savedBody, heldReuse: true, deletedSaved: true,
      heldSourceEventIds: [2, 4], note,
    });
    await page.goto(f.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(note, { exact: false })).toBeVisible({ timeout: 30_000 });
    await page.reload();
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(note, { exact: false })).toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }), "the run's transcript has hydrated").toBeVisible({ timeout: 30_000 });
    await screenshot(page, "deleted-combined-reply");
    await expect(scroller.getByText(first, { exact: false }),
      "the deleted combined reply's earlier answer is not redrawn").toHaveCount(0, { timeout: 10_000 });
    await expect(scroller.getByText(second, { exact: false }),
      "the deleted combined reply's later answer is not redrawn").toHaveCount(0, { timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("a deleted reused combined reply saved before held-final metadata keeps both answers gone after reload", async ({ page, request }) => {
  const f = await setup(request);
  const first = "First part: the beds are watered.";
  const second = "Second part: the seeds arrive on Monday.";
  const savedBody = `${first}\n\n${second}`;
  const note = "Note: I checked the greenhouse while answering.";
  const reasoning = "Checking the two parts of the reply.";
  try {
    await seedSplitTurn(request, f, {
      first, second, savedBody, heldReuse: true, heldFinalRecorded: false, reuseDecisionSource: true,
      deletedSaved: true, note,
    });
    await page.goto(f.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(note, { exact: false })).toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(reasoning, { exact: false }), "the run's transcript has hydrated").toBeVisible({ timeout: 30_000 });
    await page.reload();
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(note, { exact: false })).toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(reasoning, { exact: false }), "the run's transcript has hydrated after reload").toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(first, { exact: false }),
      "the deleted reused reply's earlier answer is not redrawn").toHaveCount(0, { timeout: 10_000 });
    await expect(scroller.getByText(second, { exact: false }),
      "the deleted reused reply's later answer is not redrawn").toHaveCount(0, { timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("a linked combined reply shows its earlier linked answer once after reload", async ({ page, request }) => {
  const f = await setup(request);
  const first = "First part: the beds need water, see [beds](https://example.test/beds).";
  const second = "Second part: the seeds arrive Monday, see [seeds](https://example.test/seeds).";
  const savedBody = `${first}\n\n${second}`;
  try {
    await seedSplitTurn(request, f, { first, second, savedBody, heldReuse: true });
    await page.goto(f.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByRole("link", { name: "seeds" })).toBeVisible({ timeout: 30_000 });
    await page.reload();
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByRole("link", { name: "seeds" })).toBeVisible({ timeout: 30_000 });
    await screenshot(page, "linked-combined-reply");
    await expect(scroller.getByRole("link", { name: "beds" }),
      "the earlier linked answer is drawn once, inside the combined reply").toHaveCount(1, { timeout: 10_000 });
    await expect(scroller.getByRole("link", { name: "seeds" }),
      "the later linked answer is drawn once, inside the combined reply").toHaveCount(1, { timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("a deleted older steered reply recorded under a legacy native-final key stays hidden", async ({ page, request }) => {
  const f = await setup(request);
  const first = "First part: the beds are watered.";
  const second = "Second part: the seeds arrive on Monday.";
  const note = "Note: I checked the greenhouse while answering.";
  try {
    await seedSplitTurn(request, f, {
      first, second, savedBody: second, deletedSaved: true, deletedLegacySteered: true, note,
    });
    await page.goto(f.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(first, { exact: false })).toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(note, { exact: false })).toBeVisible({ timeout: 10_000 });
    await expect(scroller.getByText(second, { exact: false }),
      "the deleted legacy steered answer is not drawn again from the transcript").toHaveCount(0, { timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("an unkeyed deleted reply behind ten later notes stays hidden", async ({ page, request }) => {
  const f = await setup(request);
  const first = "First part: the beds are watered.";
  const second = "Second part: the seeds arrive on Monday.";
  const notes = Array.from({ length: 10 }, (_, index) => `Note ${index + 1}: the greenhouse door was open.`);
  const reasoning = "Checking the two parts of the reply.";
  try {
    const route = await seedSplitTurn(request, f, {
      first, second, savedBody: second, deletedUnkeyedReuse: true, notes, ordinaryTask: true,
    });
    await page.goto(route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(notes[9]!, { exact: false })).toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(reasoning, { exact: false })).toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(second, { exact: false }),
      "the deleted unkeyed reply is not redrawn from the transcript").toHaveCount(0, { timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("a non-author deletion of an unkeyed reply behind ten notes stays hidden", async ({ page, request }) => {
  const f = await setup(request);
  const first = "First part: the beds are watered.";
  const second = "Second part: the seeds arrive on Monday.";
  const notes = Array.from({ length: 10 }, (_, index) => `Other note ${index + 1}: the tray is labelled.`);
  try {
    const route = await seedSplitTurn(request, f, {
      first, second, savedBody: second, deletedUnkeyedReuse: true, deletedByNonAuthor: true, notes, ordinaryTask: true,
    });
    await page.goto(route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(notes[9]!, { exact: false })).toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }))
      .toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(second, { exact: false }),
      "a non-author deleted reply is not redrawn from the transcript").toHaveCount(0, { timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("a masked unkeyed reply behind ten notes stays withdrawn", async ({ page, request }) => {
  const f = await setup(request);
  const first = "First part: the beds are watered.";
  const second = "Second part: the seeds arrive on Monday.";
  const notes = Array.from({ length: 10 }, (_, index) => `Mask note ${index + 1}: the tray is labelled.`);
  try {
    const route = await seedSplitTurn(request, f, {
      first, second, savedBody: second, maskedUnkeyedReuse: true, notes, ordinaryTask: true,
    });
    await page.goto(route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(notes[9]!, { exact: false })).toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }))
      .toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(second, { exact: false }),
      "a masked reply row is not redrawn from the transcript").toHaveCount(0, { timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("deleting a linked combined reply hides the earlier answer that lacked a recorded held final", async ({ page, request }) => {
  const f = await setup(request);
  const rawFirst = `First part: see [beds](https://paperclip.local/${f.company.issuePrefix}/issues/example).`;
  const savedFirst = `First part: see [beds](/${f.company.issuePrefix}/issues/example).`;
  const second = "Second part: the seeds arrive on Monday.";
  const savedBody = `${savedFirst}\n\n${second}`;
  const note = "Note: the combined reply was saved before deletion.";
  try {
    await seedSplitTurn(request, f, {
      first: rawFirst, second, savedBody, heldReuse: true, heldSourceEventIds: [4], deletedSaved: true, note,
    });
    await page.goto(f.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(note, { exact: false })).toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }))
      .toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByRole("link", { name: "beds" }),
      "the earlier linked answer is not redrawn after the combined reply is deleted").toHaveCount(0, { timeout: 10_000 });
    await expect(scroller.getByText(second, { exact: false }),
      "the deleted combined reply is not redrawn").toHaveCount(0, { timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("a deleted unkeyed reply behind three notes and a later reply stays hidden", async ({ page, request }) => {
  const f = await setup(request);
  const first = "First part: the beds are watered.";
  const second = "Second part: the seeds arrive on Monday.";
  const notes = [
    "Note one: the greenhouse door was open.",
    "Note two: the watering timer ran twice.",
    "Note three: the seed tray is labelled.",
  ];
  try {
    const route = await seedSplitTurn(request, f, {
      first, second, savedBody: first, secondSavedBody: second, separateUnkeyedPair: true, notes, ordinaryTask: true,
    });
    await page.goto(route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(notes[2]!, { exact: false })).toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(second, { exact: false })).toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(first, { exact: false }),
      "the deleted earlier reply outside the four-row window is not redrawn").toHaveCount(0, { timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("a failed carrier read keeps an unkeyed deleted reply hidden", async ({ page, request }) => {
  const f = await setup(request);
  const first = "First part: the beds are watered.";
  const second = "Second part: the seeds arrive on Monday.";
  const notes = Array.from({ length: 10 }, (_, index) => `Read note ${index + 1}: the tray is labelled.`);
  const sql = database();
  let restoreCarrierRead: (() => Promise<void>) | undefined;
  let runId: string | undefined;
  let issueId: string | undefined;
  try {
    const route = await seedSplitTurn(request, f, {
      first, second, savedBody: second, deletedUnkeyedReuse: true, notes, ordinaryTask: true,
      onSeed: (ids) => { runId = ids.runId; issueId = ids.issueId; },
    });
    restoreCarrierRead = await failCarrierRead(sql, issueId!);
    const runs = await json(await request.get(`/api/issues/${issueId}/runs?view=recent`));
    const failedRun = runs.find((run: { runId?: string }) => run.runId === runId);
    expect(failedRun, "the server listed the seeded run").toBeTruthy();
    expect(failedRun.answerCarriersComplete, "the carrier read failed on the server").toBe(false);
    expect(failedRun.answerCarriers, "a failed carrier read returns no carriers").toBeUndefined();
    await page.goto(route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(notes[9]!, { exact: false })).toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }))
      .toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(second, { exact: false }),
      "no unpaired transcript final is drawn when the carrier read fails").toHaveCount(0, { timeout: 10_000 });
  } finally {
    try { await restoreCarrierRead?.(); } finally {
      try { await sql.end(); } finally { await f.restore(); }
    }
  }
});

test("a steered reply that repeats the earlier answer as a whole line shows each answer once after reload", async ({ page, request }) => {
  const f = await setup(request);
  const first = "The garden beds need full sun in the morning.";
  const second = `${first}\nAlso, water the beds deeply twice a week.`;
  const steer = "Please add a watering note.";
  let savedCommentId = "";
  try {
    await seedSplitTurn(request, f, {
      first, second, savedBody: second, steer: { body: steer },
      onSeed: (ids) => { savedCommentId = ids.savedCommentId; },
    });
    await page.goto(f.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }),
      "the run's transcript has hydrated").toBeVisible({ timeout: 30_000 });
    await page.reload();
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }),
      "the run's transcript has hydrated after reload").toBeVisible({ timeout: 30_000 });
    await screenshot(page, "steered-repeated-answer");
    const bubbles = scroller.getByTestId("task-chat-agent-bubble");
    await expect(bubbles.filter({ hasText: second }),
      "the steered reply that repeats the earlier answer is drawn once").toHaveCount(1, { timeout: 10_000 });
    await expect(scroller.getByText(first, { exact: true }),
      "the earlier answer is still drawn once on its own").toHaveCount(1, { timeout: 10_000 });
    await expect(scroller.locator(`[id="comment-${savedCommentId}"]`),
      "the saved reply has one permalink").toHaveCount(1, { timeout: 10_000 });
    const text = await scroller.innerText();
    expect(text.indexOf(first), "the earlier answer is drawn before the steered reply").toBeLessThan(text.indexOf(second));
  } finally {
    await f.restore();
  }
});

test("deleting a distinct steered answer with an exact recorded source keeps the earlier answer after reload", async ({ page, request }) => {
  const f = await setup(request);
  const first = "The garden beds need full sun in the morning.";
  const second = "The seeds arrive on Monday morning.";
  const steer = "Please answer the seed part too.";
  try {
    await seedSplitTurn(request, f, {
      first, second, savedBody: second, steer: { body: steer },
      deletedSaved: true, recordedDeletedSaved: true,
    });
    await page.goto(f.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }),
      "the run's transcript has hydrated").toBeVisible({ timeout: 30_000 });
    await page.reload();
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }),
      "the run's transcript has hydrated after reload").toBeVisible({ timeout: 30_000 });
    await screenshot(page, "deleted-steered-answer");
    await expect(scroller.getByText(second, { exact: false }),
      "the deleted steered answer is not drawn again from the transcript").toHaveCount(0, { timeout: 10_000 });
    const firstPart = scroller.getByText(first, { exact: false });
    await expect(firstPart, "the earlier answer stays visible").toBeVisible({ timeout: 10_000 });
    await expect(firstPart.locator('xpath=ancestor::*[@data-work-disclosure]')).toHaveCount(0);
  } finally {
    await f.restore();
  }
});

test("deleting the middle steered answer with an exact recorded source keeps both outer answers after reload", async ({ page, request }) => {
  const f = await setup(request);
  const first = "The garden beds need full sun in the morning.";
  const second = "The seeds arrive on Monday morning.";
  const third = "The watering timer runs at six every evening.";
  try {
    await seedSplitTurn(request, f, {
      first, second, third, savedBody: second,
      steer: { body: "Please answer the seed part too." },
      secondSteer: { body: "Also mention when the timer runs." },
      deletedSaved: true, recordedDeletedSaved: true,
    });
    await page.goto(f.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }),
      "the run's transcript has hydrated").toBeVisible({ timeout: 30_000 });
    await page.reload();
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }),
      "the run's transcript has hydrated after reload").toBeVisible({ timeout: 30_000 });
    await screenshot(page, "deleted-middle-steered-answer");
    const bubbles = scroller.getByTestId("task-chat-agent-bubble");
    await expect(bubbles.filter({ hasText: second }),
      "the deleted middle answer is not drawn again from the transcript").toHaveCount(0, { timeout: 10_000 });
    await expect(bubbles.filter({ hasText: first }),
      "the first answer stays visible once").toHaveCount(1, { timeout: 10_000 });
    await expect(bubbles.filter({ hasText: third }),
      "the third answer stays visible once").toHaveCount(1, { timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("a deleted combined reply with its recorded reuse source keeps the earlier answer gone after reload", async ({ page, request }) => {
  const f = await setup(request);
  const first = "First part: the beds are watered.";
  const second = "Second part: the seeds arrive on Monday.";
  const savedBody = `${first}\n\n${second}`;
  const note = "Note: I checked the greenhouse while answering.";
  const reasoning = "Checking the two parts of the reply.";
  try {
    await seedSplitTurn(request, f, {
      first, second, savedBody, heldReuse: true, deletedSaved: true,
      heldSourceEventIds: [2, 4], reuseDecisionSource: true, note,
    });
    await page.goto(f.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(note, { exact: false })).toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(reasoning, { exact: false }),
      "the run's transcript has hydrated").toBeVisible({ timeout: 30_000 });
    await page.reload();
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(note, { exact: false })).toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(reasoning, { exact: false }),
      "the run's transcript has hydrated after reload").toBeVisible({ timeout: 30_000 });
    await screenshot(page, "deleted-combined-reuse-source");
    await expect(scroller.getByText(first, { exact: false }),
      "the deleted combined reply's earlier answer is not redrawn").toHaveCount(0, { timeout: 10_000 });
    await expect(scroller.getByText(second, { exact: false }),
      "the deleted combined reply's later answer is not redrawn").toHaveCount(0, { timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("two answers sharing a line each show once in a saved combined reply", async ({ page, request }) => {
  const f = await setup(request);
  const first = "Build\nPassed";
  const second = "Passed";
  const savedBody = "Build\nPassed\n\nTests\nPassed";
  const reasoning = "Checking the two parts of the reply.";
  try {
    await seedSplitTurn(request, f, { first, second, savedBody });
    await page.goto(f.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(reasoning, { exact: false }),
      "the run's transcript has hydrated").toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(savedBody, { exact: false })).toBeVisible({ timeout: 30_000 });
    await screenshot(page, "shared-line-combined-reply");
    await expect(scroller.getByText(first, { exact: false }),
      "the earlier answer is drawn once, inside the combined reply").toHaveCount(1, { timeout: 10_000 });
    await expect(scroller.getByText("Tests", { exact: false }),
      "the combined reply is drawn once").toHaveCount(1, { timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("an unkeyed saved reply written after a steer was sent but before the run read it shows once after reload", async ({ page, request }) => {
  const f = await setup(request);
  const first = "The garden beds need full sun in the morning.";
  const second = "The seeds arrive on Monday morning.";
  const steer = "Please answer the seed part too.";
  try {
    await seedSplitTurn(request, f, {
      first, second, savedBody: second, steer: { body: steer },
      secondBeforeSteerRead: true, unrecordedSavedReply: true,
    });
    await page.goto(f.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }),
      "the run's transcript has hydrated").toBeVisible({ timeout: 30_000 });
    await page.reload();
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }),
      "the run's transcript has hydrated after reload").toBeVisible({ timeout: 30_000 });
    await screenshot(page, "unkeyed-before-steer-read");
    await expect(scroller.getByText(first, { exact: false }),
      "the earlier answer stays visible").toBeVisible({ timeout: 10_000 });
    await expect(scroller.getByText(second, { exact: false }),
      "the steer-bound unkeyed answer appears once").toHaveCount(1, { timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("deleting a reused steered answer while its run is the live tail keeps the earlier answer", async ({ page, request }) => {
  const f = await setup(request);
  const first = "The garden beds need full sun in the morning.";
  const second = "The seeds arrive on Monday morning.";
  const steer = "Please answer the seed part too.";
  let runId: string | undefined;
  try {
    await seedSplitTurn(request, f, {
      first, second, savedBody: second, steer: { body: steer },
      heldReuse: true, deletedSaved: true, liveTail: true,
      onSeed: (ids) => { runId = ids.runId; },
    });
    await page.goto(f.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }),
      "the run's transcript has hydrated").toBeVisible({ timeout: 30_000 });
    await screenshot(page, "reused-deleted-live-tail");
    const firstPart = scroller.getByText(first, { exact: false });
    await expect(firstPart, "the earlier answer stays visible on the live tail").toBeVisible({ timeout: 10_000 });
    await expect(scroller.getByText(second, { exact: false }),
      "the deleted reused answer is not drawn on the live tail").toHaveCount(0, { timeout: 10_000 });
    await page.reload();
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }),
      "the run's transcript has hydrated after reload").toBeVisible({ timeout: 30_000 });
    const firstAfterReload = scroller.getByText(first, { exact: false });
    await expect(firstAfterReload, "the earlier answer stays visible after reload").toBeVisible({ timeout: 10_000 });
    await expect(scroller.getByText(second, { exact: false }),
      "the deleted reused answer is not drawn after reload").toHaveCount(0, { timeout: 10_000 });
  } finally {
    await settleSeededRun(runId);
    await f.restore();
  }
});

test("a failed carrier read with no carriers closes an unkeyed deleted reply on the live tail", async ({ page, request }) => {
  const f = await setup(request);
  const first = "The garden beds need full sun in the morning.";
  const second = "The seeds arrive on Monday morning.";
  const sql = database();
  let restoreCarrierRead: (() => Promise<void>) | undefined;
  let runId: string | undefined;
  let issueId: string | undefined;
  try {
    await seedSplitTurn(request, f, {
      first, second, savedBody: second, deletedUnkeyedReuse: true, liveTail: true,
      onSeed: (ids) => { runId = ids.runId; issueId = ids.issueId; },
    });
    restoreCarrierRead = await failCarrierRead(sql, issueId!);
    const runs = await json(await request.get(`/api/issues/${issueId}/runs?view=recent`));
    const failedRun = runs.find((run: { runId?: string }) => run.runId === runId);
    expect(failedRun, "the server listed the seeded run").toBeTruthy();
    expect(failedRun.answerCarriersComplete, "the carrier read failed on the server").toBe(false);
    expect(failedRun.answerCarriers, "a failed carrier read returns no carriers").toBeUndefined();
    await page.goto(f.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }),
      "the run's transcript has hydrated").toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(second, { exact: false }),
      "no unpaired transcript final is drawn when the carrier read fails on the live tail").toHaveCount(0, { timeout: 10_000 });
  } finally {
    try { await restoreCarrierRead?.(); } finally {
      try {
        await sql.end();
      } finally {
        try { await settleSeededRun(runId); } finally { await f.restore(); }
      }
    }
  }
});

test("a real reused steered reply records only a distinct line in its own slot, so deleting it keeps the earlier answer", async ({ page, request }) => {
  const f = await setup(request);
  const first = "Passed";
  const second = "Tests\nPassed";
  const steer = "Please add the test result.";
  let savedCommentId = "";
  try {
    const seeded = await finishRealReusedOrdinarySplitTurn(request, f, {
      first, second, savedBody: second, steer,
    });
    savedCommentId = seeded.savedCommentId;
    await page.goto(seeded.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText("Checking the build result.", { exact: false }),
      "the run's transcript has hydrated").toBeVisible({ timeout: 30_000 });
    await page.reload();
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText("Checking the build result.", { exact: false }),
      "the run's transcript has hydrated after reload").toBeVisible({ timeout: 30_000 });
    const bubbles = scroller.getByTestId("task-chat-agent-bubble");
    await expect(scroller.getByText(first, { exact: true }),
      "the earlier answer shows once in its own slot").toHaveCount(1, { timeout: 10_000 });
    await expect(bubbles.filter({ hasText: second }),
      "the steered reply shows once in its own slot").toHaveCount(1, { timeout: 10_000 });
    const text = await scroller.innerText();
    expect(text.indexOf(first), "the earlier answer is drawn before the steered reply").toBeLessThan(text.indexOf(second));
    const sql = database();
    try {
      await sql`update issue_comments set deleted_at = now(), deleted_by_type = 'user',
        deleted_by_user_id = 'local-board' where id = ${savedCommentId}`;
    } finally {
      await sql.end();
    }
    await page.reload();
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText("Checking the build result.", { exact: false }),
      "the run's transcript has hydrated after deleting the reply").toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(first, { exact: true }),
      "the earlier answer still shows after the later answer is deleted").toHaveCount(1, { timeout: 10_000 });
    await expect(scroller.getByText(second, { exact: false }),
      "the deleted later answer stays hidden").toHaveCount(0, { timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("after a heard steer, a later answer is saved as its own reply and the earlier answer shows once", async ({ page, request }) => {
  const f = await setupDistinct(request);
  const first = "Build\nPassed";
  const second = "Passed";
  const steer = "What is the status?";
  try {
    const seeded = await finishRealReusedOrdinarySplitTurn(request, f, {
      first, second, savedBody: first, steer, savedBeforeSteer: true,
    });
    let laterCommentId = "";
    const sql = database();
    try {
      const [row] = await sql`select result_json from heartbeat_runs where id = ${seeded.runId}`;
      const decision = (row?.result_json as { presentationDecision?: { commentId?: string; commentAction?: string } } | undefined)
        ?.presentationDecision;
      expect.soft(decision?.commentId, "the writer does not attach the later answer to the earlier slot's comment")
        .not.toBe(seeded.savedCommentId);
      expect.soft(decision?.commentAction, "the later answer is saved as its own reply").toBe("create");
      laterCommentId = decision?.commentId ?? "";
      const saved = await sql`select id, body from issue_comments
        where created_by_run_id = ${seeded.runId} and deleted_at is null order by created_at`;
      expect.soft(saved.some((comment: { id: string; body: string }) =>
        comment.id === seeded.savedCommentId && comment.body === first),
        "the earlier unkeyed answer keeps its comment").toBe(true);
      expect.soft(saved.some((comment: { id: string; body: string }) =>
        comment.id === laterCommentId && comment.body === second),
        "the later answer has its own comment in its own slot").toBe(true);
    } finally {
      await sql.end();
    }
    await page.goto(seeded.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText("Checking the build result.", { exact: false }),
      "the run's transcript has hydrated").toBeVisible({ timeout: 30_000 });
    await page.reload();
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText("Checking the build result.", { exact: false }),
      "the run's transcript has hydrated after reload").toBeVisible({ timeout: 30_000 });
    await screenshot(page, "later-answer-after-heard-steer");
    const bubbles = scroller.getByTestId("task-chat-agent-bubble");
    await expect(bubbles.filter({ hasText: first }),
      "the earlier answer shows once").toHaveCount(1, { timeout: 10_000 });
    await expect(scroller.getByText(first, { exact: true }),
      "the earlier answer is not drawn twice").toHaveCount(1, { timeout: 10_000 });
    await expect(scroller.getByText(second, { exact: true }),
      "the later answer shows once").toHaveCount(1, { timeout: 10_000 });
    await expect(scroller.locator(`[id="comment-${seeded.savedCommentId}"]`),
      "the earlier answer keeps one permalink").toHaveCount(1, { timeout: 10_000 });
    await expect(scroller.locator(`[id="comment-${laterCommentId}"]`),
      "the later answer has one permalink").toHaveCount(1, { timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("an existing cross-slot reused decision shows the earlier answer once and the later answer once", async ({ page, request }) => {
  const f = await setupDistinct(request);
  const first = "Build\nPassed";
  const second = "Passed";
  const steer = "What is the status?";
  try {
    const route = await seedSplitTurn(request, f, {
      first, second, savedBody: first, savedBeforeSteer: true,
      heldReuse: true, reuseDecisionSource: true, steer: { body: steer },
    });
    await page.goto(route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }),
      "the run's transcript has hydrated").toBeVisible({ timeout: 30_000 });
    await page.reload();
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }),
      "the run's transcript has hydrated after reload").toBeVisible({ timeout: 30_000 });
    await screenshot(page, "existing-cross-slot-reused-decision");
    const bubbles = scroller.getByTestId("task-chat-agent-bubble");
    await expect(bubbles.filter({ hasText: first }),
      "the earlier answer shows once").toHaveCount(1, { timeout: 10_000 });
    await expect(scroller.getByText(first, { exact: true }),
      "the earlier answer is not drawn twice from the saved comment").toHaveCount(1, { timeout: 10_000 });
    await expect(scroller.getByText(second, { exact: true }),
      "the later final is drawn once in its own slot").toHaveCount(1, { timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("deleting a legacy unkeyed reused answer after a heard steer keeps the independent earlier answer", async ({ page, request }) => {
  const f = await setupDistinct(request);
  const first = "The garden beds need full sun in the morning.";
  const second = "The seeds arrive on Monday morning.";
  const steer = "Please answer the seed part too.";
  try {
    const route = await seedSplitTurn(request, f, {
      first, second, savedBody: second, deletedUnkeyedReuse: true,
      steer: { body: steer }, ordinaryTask: true,
    });
    await page.goto(route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }),
      "the run's transcript has hydrated").toBeVisible({ timeout: 30_000 });
    await page.reload();
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }),
      "the run's transcript has hydrated after reload").toBeVisible({ timeout: 30_000 });
    await screenshot(page, "deleted-legacy-reused-after-heard-steer");
    const firstPart = scroller.getByText(first, { exact: false });
    await expect(firstPart, "the independent earlier answer stays visible").toBeVisible({ timeout: 10_000 });
    await expect(firstPart.locator('xpath=ancestor::*[@data-work-disclosure]')).toHaveCount(0);
    await expect(scroller.getByText(second, { exact: false }),
      "the deleted legacy reused answer stays hidden").toHaveCount(0, { timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("a reader-masked billing reply does not show the deleted original text before or after reload", async ({ page, request }) => {
  const f = await setup(request);
  const first = "First part: the soil is ready.";
  const original = "Second part: the billing contact is Dana at dana@example.test.";
  const maskedBody = "Second part: the billing contact is masked for this reader.";
  const reasoning = "Checking the two parts of the reply.";
  let savedCommentId = "";
  try {
    await seedSplitTurn(request, f, {
      first, second: original, savedBody: maskedBody, maskedSaved: true,
      onSeed: (ids) => { savedCommentId = ids.savedCommentId; },
    });
    await page.setViewportSize({ width: 1440, height: 900 });
    await page.goto(f.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(reasoning, { exact: false }),
      "the run's transcript has hydrated").toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(maskedBody, { exact: false }),
      "the reader sees the masked reply text").toBeVisible({ timeout: 10_000 });
    await expect(scroller.getByText(original, { exact: false }),
      "the original billing text is not shown").toHaveCount(0, { timeout: 10_000 });
    await screenshot(page, "masked-billing-1440x900");

    await page.reload();
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(reasoning, { exact: false }),
      "the run's transcript has hydrated after reload").toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(maskedBody, { exact: false })).toBeVisible({ timeout: 10_000 });
    await expect(scroller.getByText(original, { exact: false }),
      "the original billing text stays hidden after reload").toHaveCount(0, { timeout: 10_000 });
    await screenshot(page, "masked-billing-reloaded-1440x900");

    await page.setViewportSize({ width: 390, height: 844 });
    await page.reload();
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(reasoning, { exact: false }),
      "the run's transcript has hydrated on mobile").toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(maskedBody, { exact: false })).toBeVisible({ timeout: 10_000 });
    await expect(scroller.getByText(original, { exact: false }),
      "the original billing text stays hidden on mobile").toHaveCount(0, { timeout: 10_000 });
    await screenshot(page, "masked-billing-reloaded-390x844");

    const sql = database();
    try {
      await sql`update issue_comments set deleted_at = now(), deleted_by_type = 'user',
        deleted_by_user_id = 'local-board', body = '' where id = ${savedCommentId}`;
    } finally {
      await sql.end();
    }
    await page.setViewportSize({ width: 1440, height: 900 });
    await page.reload();
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(reasoning, { exact: false }),
      "the run's transcript has hydrated after deletion").toBeVisible({ timeout: 30_000 });
    await screenshot(page, "deleted-masked-billing-1440x900");

    await page.setViewportSize({ width: 390, height: 844 });
    await page.reload();
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(reasoning, { exact: false }),
      "the run's transcript has hydrated after deletion on mobile").toBeVisible({ timeout: 30_000 });
    await screenshot(page, "deleted-masked-billing-390x844");
    await expect(scroller.getByText(maskedBody, { exact: false }),
      "the deleted masked reply is gone").toHaveCount(0, { timeout: 10_000 });
    await expect(scroller.getByText(original, { exact: false }),
      "the deleted original billing text is not shown").toHaveCount(0, { timeout: 10_000 });
    await expect(scroller.getByText(first, { exact: false }),
      "the earlier answer stays visible after the masked reply is deleted").toBeVisible({ timeout: 10_000 });

    await page.setViewportSize({ width: 1440, height: 900 });
    await page.reload();
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(reasoning, { exact: false }),
      "the run's transcript has hydrated after deletion at desktop").toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(original, { exact: false }),
      "the deleted original billing text stays hidden at desktop").toHaveCount(0, { timeout: 10_000 });
    await expect(scroller.getByText(first, { exact: false }),
      "the earlier answer stays visible after the masked reply is deleted at desktop").toBeVisible({ timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("a masked combined reuse with both a decision source and held ids hides both originals and keeps an independent answer after reload", async ({ page, request }) => {
  const f = await setup(request);
  const first = "First part: the beds are watered.";
  const second = "Second part: the seeds arrive on Monday.";
  const independent = "Third part: the watering timer runs at six every evening.";
  const savedBody = `${first}\n\n${second}`;
  const reasoning = "Checking the two parts of the reply.";
  try {
    await seedSplitTurn(request, f, {
      first, second, third: independent, savedBody, secondSavedBody: independent,
      heldReuse: true, heldSourceEventIds: [2, 4], reuseDecisionSource: true,
      maskedSaved: true, redactedSavedBody: true,
    });
    await page.setViewportSize({ width: 1440, height: 900 });
    await page.goto(f.route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(reasoning, { exact: false }),
      "the run's transcript has hydrated").toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(first, { exact: false }),
      "the first masked original is not shown").toHaveCount(0, { timeout: 10_000 });
    await expect(scroller.getByText(second, { exact: false }),
      "the second masked original is not shown").toHaveCount(0, { timeout: 10_000 });
    await expect(scroller.getByText(independent, { exact: true }),
      "the independent answer is drawn once").toHaveCount(1, { timeout: 10_000 });
    await screenshot(page, "masked-combined-reuse-1440x900");

    await page.reload();
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(reasoning, { exact: false }),
      "the run's transcript has hydrated after reload").toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(first, { exact: false }),
      "the first masked original stays hidden after reload").toHaveCount(0, { timeout: 10_000 });
    await expect(scroller.getByText(second, { exact: false }),
      "the second masked original stays hidden after reload").toHaveCount(0, { timeout: 10_000 });
    await expect(scroller.getByText(independent, { exact: true }),
      "the independent answer stays once after reload").toHaveCount(1, { timeout: 10_000 });
    await screenshot(page, "masked-combined-reuse-reloaded-1440x900");

    await page.setViewportSize({ width: 390, height: 844 });
    await page.reload();
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(reasoning, { exact: false }),
      "the run's transcript has hydrated on mobile").toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(first, { exact: false }),
      "the first masked original stays hidden on mobile").toHaveCount(0, { timeout: 10_000 });
    await expect(scroller.getByText(second, { exact: false }),
      "the second masked original stays hidden on mobile").toHaveCount(0, { timeout: 10_000 });
    await expect(scroller.getByText(independent, { exact: true }),
      "the independent answer stays once on mobile").toHaveCount(1, { timeout: 10_000 });
    await screenshot(page, "masked-combined-reuse-reloaded-390x844");
  } finally {
    await f.restore();
  }
});

test("a saved reply that is exactly the earlier answer shows once when the later answer repeats one of its lines", async ({ page, request }) => {
  const f = await setupDistinct(request);
  const first = "Build\nPassed";
  const second = "Passed";
  try {
    // One steering slot: the saved reply's whole body is the earlier answer, and the writer recorded
    // only the later answer, a line inside it, as held.
    const route = await seedSplitTurn(request, f, {
      first, second, savedBody: first, heldReuse: true, reuseDecisionSource: true,
    });
    await page.goto(route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }),
      "the run's transcript has hydrated").toBeVisible({ timeout: 30_000 });
    await page.reload();
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }),
      "the run's transcript has hydrated after reload").toBeVisible({ timeout: 30_000 });
    await screenshot(page, "one-slot-exact-earlier-answer");
    const builds = async () => (await scroller.innerText()).split("Build").length - 1;
    await expect.poll(builds, { message: "the earlier answer's first line is drawn once", timeout: 10_000 }).toBe(1);
    expect(await builds(), "and stays drawn once").toBe(1);
  } finally {
    await f.restore();
  }
});

test("deleting an unrelated note after a heard steer keeps the independent earlier answer", async ({ page, request }) => {
  const f = await setupDistinct(request);
  const first = "The garden beds need full sun in the morning.";
  const second = "The seeds arrive on Monday morning.";
  const steer = "Please answer the seed part too.";
  const note = "Note: the greenhouse door was open.";
  let runId = "";
  try {
    const route = await seedSplitTurn(request, f, {
      first, second, savedBody: second, steer: { body: steer }, note, ordinaryTask: true,
      onSeed: (ids) => { runId = ids.runId; },
    });
    await page.goto(route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText(note, { exact: false }), "the note is drawn").toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(first, { exact: false }), "the earlier answer shows before the deletion")
      .toHaveCount(1, { timeout: 10_000 });
    const sql = database();
    try {
      await sql`update issue_comments set deleted_at = now(), deleted_by_type = 'user', deleted_by_user_id = 'local-board'
        where created_by_run_id = ${runId} and body = ${note}`;
    } finally {
      await sql.end();
    }
    await page.reload();
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }),
      "the run's transcript has hydrated after reload").toBeVisible({ timeout: 30_000 });
    await screenshot(page, "deleted-unrelated-note-after-heard-steer");
    await expect(scroller.getByText(note, { exact: false }), "the deleted note is gone").toHaveCount(0, { timeout: 10_000 });
    await expect(scroller.getByText(first, { exact: false }),
      "the independent earlier answer stays after the note is deleted").toHaveCount(1, { timeout: 10_000 });
    await expect(scroller.getByText(second, { exact: false }), "the saved later answer stays").toHaveCount(1, { timeout: 10_000 });
  } finally {
    await f.restore();
  }
});

test("Copy on a failed turn whose reused reply was deleted never copies the deleted answers", async ({ page, request }) => {
  const f = await setupDistinct(request);
  const first = "First part: the beds are watered.";
  const second = "Second part: the seeds arrive on Monday.";
  const savedBody = `${first}\n\n${second}`;
  let runId = "";
  try {
    const route = await seedSplitTurn(request, f, {
      first, second, savedBody, heldReuse: true, deletedSaved: true, heldSourceEventIds: [2, 4], reuseDecisionSource: true,
      onSeed: (ids) => { runId = ids.runId; },
    });
    const sql = database();
    try {
      await sql`update heartbeat_runs set status = 'failed' where id = ${runId}`;
    } finally {
      await sql.end();
    }
    await page.goto(route);
    const scroller = page.locator(SCROLLER);
    await expect(scroller).toBeVisible({ timeout: 45_000 });
    await expect(scroller.getByText("Checking the two parts of the reply.", { exact: false }),
      "the run's transcript has hydrated").toBeVisible({ timeout: 30_000 });
    await expect(scroller.getByText(first, { exact: false }), "the deleted earlier answer is not drawn").toHaveCount(0);
    await expect(scroller.getByText(second, { exact: false }), "the deleted later answer is not drawn").toHaveCount(0);
    const copy = scroller.getByRole("button", { name: "Copy message" }).last();
    await expect(copy, "the failed turn offers Copy").toBeVisible({ timeout: 10_000 });
    await page.context().grantPermissions(["clipboard-read", "clipboard-write"], { origin: new URL(page.url()).origin });
    await page.evaluate(() => navigator.clipboard.writeText(""));
    await copy.click();
    await screenshot(page, "failed-turn-copy-after-deleted-reuse");
    const copied = await page.evaluate(() => navigator.clipboard.readText());
    expect(copied, "Copy leaves out the deleted earlier answer").not.toContain(first);
    expect(copied, "Copy leaves out the deleted later answer").not.toContain(second);
  } finally {
    await f.restore();
  }
});
