import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { agents, documentAnnotationComments, documentAnnotationThreads, documents, heartbeatRuns, issueComments,
  issueDocuments, issues, issueThreadInteractions } from "@paperclipai/db";
import { expect, it } from "vitest";
import { REDACTED_EVENT_VALUE } from "../redaction.js";
import { buildPaperclipWakePayload, createHeartbeatRunPreparation } from "../services/heartbeat/run-preparation.js";
import { prepareHeartbeatTaskContext } from "../services/heartbeat/task-context.js";
import { issueService } from "../services/issues.js";
import { ensureNativeCompletionContract, nativeCompletionRequestsWithSources } from "../services/native-runtime/completion-contracts.js";
import { buildNativeSessionHandoff } from "../services/native-runtime/native-session-handoff.js";
import { maskProviderInputAfterEnvironment, providerInputRedactor } from "../services/provider-input-redaction.js";
import { createDurableRunLogStore } from "../services/run-log-store.js";
import { createRunOutputSecretStore, runContextWithRedactionHistory } from "../services/run-secret-redaction.js";
import { preparedContextSnapshot } from "../services/withheld-answers.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("provider input excerpts", () => {
  const ctx = useEmbeddedPostgres("paperclip-provider-excerpts-");
  // The newest board chat message can use the full wake budget when no other message is owed.
  const boardChatLimit = 12_000;

  async function task(chat = false) {
    const { db } = ctx;
    const { companyId, userId } = await seedCompanyWithBoardAccess(db, "Excerpts");
    const [agent] = await db.insert(agents).values({ companyId, name: "Worker", adapterType: "paperclip_runner" }).returning();
    const issueId = randomUUID(), runId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Excerpts", assigneeAgentId: agent!.id,
      ...(chat ? { conversationAgentId: agent!.id, conversationUserId: userId, conversationState: "active" } : {}) });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: agent!.id, invocationSource: "on_demand",
      status: "running", nativeIssueId: issueId, contextSnapshot: { issueId } });
    const scope = { companyId, issueId, runId };
    const register = (value: string) => createRunOutputSecretStore(db).registerAll(companyId, runId, [value]);
    return { ...scope, scope, agent: agent!, userId, register };
  }

  it("fails wake setup without carrying local decryption diagnostics into the run failure", async () => {
    const f = await task();
    await f.register(randomUUID());
    const wake = () => buildPaperclipWakePayload({ db: ctx.db, companyId: f.companyId, runId: f.runId,
      contextSnapshot: { issueId: f.issueId, wakeReason: "issue_assigned" } });
    expect(await wake()).not.toBeNull();
    await ctx.db.update(heartbeatRuns).set({ contextSnapshot: sql`jsonb_set(${heartbeatRuns.contextSnapshot},
      '{paperclipOutputSecretRedactions,0,material,tag}', to_jsonb(${Buffer.alloc(16).toString("base64")}::text))` })
      .where(eq(heartbeatRuns.id, f.runId));
    const result = await wake().then(() => "sent", (error: Error) => {
      if (/fingerprint|original error/i.test(String(error.stack))) return "diagnostic";
      return error.message === "provider_input_unmaskable" && !error.cause ? "safe refusal" : "other";
    });
    expect(result).toBe("safe refusal");
  });

  it("refuses a registered field-shaped data key in stored wake metadata without blocking fixed fields", async () => {
    const f = await task();
    const value = `Field${randomUUID().replaceAll("-", "")}`;
    await f.register(value);
    await f.register("metadata");
    const read = async (key: string) => {
      const [comment] = await ctx.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId,
        authorUserId: f.userId, body: "Plain message",
        // Historical JSON can carry keys outside the current write schema.
        metadata: sql`${JSON.stringify({ version: 1, [key]: "plain" })}::jsonb` }).returning();
      return buildPaperclipWakePayload({ db: ctx.db, companyId: f.companyId, runId: f.runId,
        contextSnapshot: { issueId: f.issueId, wakeCommentIds: [comment!.id] } })
        .then(wake => JSON.stringify(wake).includes(value) ? "exposed" : wake?.comments[0]?.body,
          (error: Error) => error.message);
    };
    expect(await read("ordinaryField")).toBe("Plain message");
    expect(await read(value)).toBe("provider_input_id_holds_registered_value");
  });

  it("keeps a whole URL password hidden when it overlaps a registered value in fresh history", async () => {
    const f = await task();
    const inner = randomUUID(), rest = randomUUID();
    const url = `https://example:${inner}${rest}@example.test/path`;
    const outer = `outer-${randomUUID()}-https://example:${randomUUID()}@example.test/end`;
    await f.register(inner);
    await f.register(outer);
    const before = new Date();
    for (const body of [`Before ${url} after`, `Keep ${outer} here`, `Also ${inner} only`]) {
      await ctx.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorUserId: f.userId, body, createdAt: before });
    }
    const text = await buildNativeSessionHandoff({ db: ctx.db, ...f.scope, agentId: f.agent.id, before });
    expect({ password: text?.includes(rest), registered: text?.includes(inner),
      url: text?.includes(`Before https://example:${REDACTED_EVENT_VALUE}@example.test/path after`),
      enclosing: text?.includes(`Keep ${REDACTED_EVENT_VALUE} here`), plain: text?.includes(`Also ${REDACTED_EVENT_VALUE} only`) })
      .toEqual({ password: false, registered: false, url: true, enclosing: true, plain: true });
  });

  it("keeps instructions between overlapping and separate masks in one fresh history message", async () => {
    const f = await task();
    const inner = randomUUID(), rest = randomUUID(), other = randomUUID();
    const url = `https://example:${inner}${rest}@example.test/path`;
    const enclosing = `prefix-${randomUUID()}-https://user:${randomUUID()}@example.test/end`;
    for (const value of [inner, other, enclosing]) await f.register(value);
    const before = new Date();
    const body = `Start ${other}. Check ${url} then send the report to the team. Use ${inner} and archive ${enclosing} today.`;
    await ctx.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorUserId: f.userId, body, createdAt: before });
    const text = await buildNativeSessionHandoff({ db: ctx.db, ...f.scope, agentId: f.agent.id, before });
    const marker = REDACTED_EVENT_VALUE;
    const expected = `Start ${marker}. Check https://example:${marker}@example.test/path then send the report to the team. Use ${marker} and archive ${marker} today.`;
    expect({ kept: text?.includes(expected), leaked: [inner, rest, other, "prefix-"].some(value => text?.includes(value)) })
      .toEqual({ kept: true, leaked: false });
  });

  it.each([false, true])("stores a whole-character completion when masking moves an emoji to the cut (late: %s)", async late => {
    const f = await task(true);
    const { db } = ctx;
    const value = randomUUID().slice(0, 16);
    const lead = "a".repeat(boardChatLimit - REDACTED_EVENT_VALUE.length - 1);
    if (!late) await f.register(value);
    const [comment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId,
      authorUserId: f.userId, authorType: "user", body: value + lead + "🌳 ending" }).returning();
    const context: Record<string, unknown> = { issueId: f.issueId, taskId: f.issueId, conversationMode: true,
      wakeReason: "issue_commented", source: "issue.comment", wakeCommentId: comment!.id, wakeCommentIds: [comment!.id] };
    const preparation = createHeartbeatRunPreparation(db);
    const issue = await preparation.getIssueExecutionContext(f.companyId, f.issueId);
    const { paperclipWakePayload, safeWakeComments, safeWakeCommentContext, refreshProviderExcerpts } = await prepareHeartbeatTaskContext(db, {
      run: { id: f.runId }, agent: f.agent, task: { issueRef: issue, issueContext: issue, context, taskSession: null },
      policy: { trustPreset: { kind: "standard" }, experimentalInstanceSettings: {}, recovering: false },
      services: { issuesSvc: issueService(db), getPinnedSkillTestContext: preparation.getPinnedSkillTestContext },
    });
    if (late) await f.register(value);
    const locals = await maskProviderInputAfterEnvironment(db, f.scope, context,
      { paperclipWakePayload, safeWakeComments, safeWakeCommentContext }, refreshProviderExcerpts);
    const { requests } = nativeCompletionRequestsWithSources(locals.safeWakeComments);
    const saved = await ensureNativeCompletionContract({ db, companyId: f.companyId, issue: issue!, actorId: f.agent.id,
      immediateRequests: requests }).then(({ row }) => row.issueId === f.issueId, () => false);
    const expected = REDACTED_EVENT_VALUE + lead;
    expect({ saved, request: requests[0] === expected, wake: locals.paperclipWakePayload?.comments[0]?.body === expected,
      full: (context.paperclipWakeComment as { body: string }).body === expected + "🌳 ending" })
      .toEqual({ saved: true, request: true, wake: true, full: true });
  });

  it("keeps the full board chat supplement when an environment value contains a previously masked value", async () => {
    const f = await task(true);
    const { db } = ctx;
    const earlier = randomUUID();
    const late = `prefix-${earlier}-suffix`;
    const tail = " Keep the last instruction.";
    const padding = "x".repeat(boardChatLimit);
    await f.register(earlier);
    const [comment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId,
      authorUserId: f.userId, authorType: "user", body: `Use ${late} ${padding}${tail}` }).returning();
    const context: Record<string, unknown> = { issueId: f.issueId, taskId: f.issueId, conversationMode: true,
      wakeReason: "issue_commented", source: "issue.comment", wakeCommentId: comment!.id, wakeCommentIds: [comment!.id] };
    const preparation = createHeartbeatRunPreparation(db);
    const issue = await preparation.getIssueExecutionContext(f.companyId, f.issueId);
    const prepared = await prepareHeartbeatTaskContext(db, {
      run: { id: f.runId }, agent: f.agent, task: { issueRef: issue, issueContext: issue, context, taskSession: null },
      policy: { trustPreset: { kind: "standard" }, experimentalInstanceSettings: {}, recovering: false },
      services: { issuesSvc: issueService(db), getPinnedSkillTestContext: preparation.getPinnedSkillTestContext },
    });
    await f.register(late);
    const { paperclipWakePayload, safeWakeComments, safeWakeCommentContext, refreshProviderExcerpts } = prepared;
    const locals = await maskProviderInputAfterEnvironment(db, f.scope, context,
      { paperclipWakePayload, safeWakeComments, safeWakeCommentContext }, refreshProviderExcerpts);
    const full = (context.paperclipWakeComment as { body: string }).body;
    const preview = (context.paperclipWake as { comments: { body: string }[] }).comments[0]!.body;
    const expected = `Use ${REDACTED_EVENT_VALUE} ${padding}${tail}`;
    expect({ full: full === expected, local: locals.safeWakeCommentContext?.body === expected,
      exact: preview === expected.slice(0, boardChatLimit), supplement: full.startsWith(preview) && full.endsWith(tail) })
      .toEqual({ full: true, local: true, exact: true, supplement: true });
  });

  it("keeps the whole connection string masked at the end of a long board message after registering its host and port", async () => {
    const f = await task(true);
    const { db } = ctx;
    const password = randomUUID();
    const connection = `postgres://worker:${password}@db.internal`;
    const lead = "x".repeat(boardChatLimit + 12) + " Use ";
    await f.register(connection);
    const [comment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId,
      authorUserId: f.userId, authorType: "user", body: lead + connection }).returning();
    const context: Record<string, unknown> = { issueId: f.issueId, taskId: f.issueId, conversationMode: true,
      wakeReason: "issue_commented", source: "issue.comment", wakeCommentId: comment!.id, wakeCommentIds: [comment!.id] };
    const preparation = createHeartbeatRunPreparation(db);
    const issue = await preparation.getIssueExecutionContext(f.companyId, f.issueId);
    const { paperclipWakePayload, safeWakeComments, safeWakeCommentContext, refreshProviderExcerpts } = await prepareHeartbeatTaskContext(db, {
      run: { id: f.runId }, agent: f.agent, task: { issueRef: issue, issueContext: issue, context, taskSession: null },
      policy: { trustPreset: { kind: "standard" }, experimentalInstanceSettings: {}, recovering: false },
      services: { issuesSvc: issueService(db), getPinnedSkillTestContext: preparation.getPinnedSkillTestContext },
    });
    const expected = lead + REDACTED_EVENT_VALUE;
    expect((context.paperclipWakeComment as { body: string }).body === expected).toBe(true);
    await f.register("db.internal:5432");
    const locals = await maskProviderInputAfterEnvironment(db, f.scope, context,
      { paperclipWakePayload, safeWakeComments, safeWakeCommentContext }, refreshProviderExcerpts);
    const full = (context.paperclipWakeComment as { body: string }).body;
    const preview = locals.paperclipWakePayload?.comments[0];
    expect({ leaked: JSON.stringify([locals, context]).includes(password), full: full === expected,
      local: locals.safeWakeCommentContext?.body === expected, clipped: preview?.bodyTruncated,
      prefix: preview?.body === expected.slice(0, boardChatLimit) })
      .toEqual({ leaked: false, full: true, local: true, clipped: true, prefix: true });
  });

  it("projects seeded registration orders and cut positions from the original text", async ({ onTestFinished }) => {
    const basePath = await mkdtemp(join(tmpdir(), "provider-excerpt-log-"));
    onTestFinished(() => rm(basePath, { recursive: true, force: true }));
    const logs = createDurableRunLogStore({ basePath });
    const seed = 0x28261200, count = 36;
    console.info(`Provider excerpt seed=${seed}, cases=${count}`);
    let state = seed;
    const random = (limit: number) => Math.floor(((state = (Math.imul(state, 1664525) + 1013904223) >>> 0) / 2 ** 32) * limit);
    const word = (length: number) => Array.from({ length }, () => String.fromCharCode(65 + random(26))).join("");
    for (let index = 0; index < count; index++) {
      const chat = index % 2 === 1;
      const limit = chat ? boardChatLimit : 1_200;
      const growth = index >= 34;
      const order = growth ? "late" : ["prefix", "suffix", "early", "late"][Math.floor(index / 2) % 4];
      const name = index === 0 ? "annotation fits after early prefix" : index === 1 ? "preview ends in unrelated HTTPS scheme"
        : growth ? `mask grows past ${limit}` : `${limit} ${order} ${index}`;
      const first = growth ? word(8) : index === 1 ? "https://" + word(40) : word(index === 0 ? 64 : 16 + random(60));
      const last = growth ? first : word(index < 2 ? 16 : 12 + random(20));
      const value = growth ? first : first + last;
      const lead = growth || index === 1 ? "" : "x".repeat(index === 0 ? 1_150 : limit - random(first.length + last.length + 10));
      const tail = growth ? "x".repeat(limit - 14) + " HOLD"
        : index === 0 ? " end" : index === 1 ? "x".repeat(11_978) + "https://example.test/keep"
        : "y".repeat(1 + random(115)) + " end";
      const body = lead + value + tail, expected = lead + REDACTED_EVENT_VALUE + tail;
      const f = await task(chat);
      const { db } = ctx;
      const { companyId, issueId } = f;
      if (index !== 1 && order !== "late") await f.register(order === "prefix" ? first : order === "suffix" ? last : value);
      const context: Record<string, unknown> = { issueId, taskId: issueId, conversationMode: chat, wakeReason: "issue_commented" };
      if (chat) {
        const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorUserId: f.userId, authorType: "user", body }).returning();
        Object.assign(context, { source: "issue.comment", wakeCommentId: comment!.id, wakeCommentIds: [comment!.id] });
      } else {
        const [doc] = await db.insert(documents).values({ companyId, latestBody: "Document" }).returning();
        const documentId = doc!.id, documentKey = "notes";
        await db.insert(issueDocuments).values({ companyId, issueId, documentId, key: documentKey });
        const position = { normalizedStart: 0, normalizedEnd: 1, markdownStart: 0, markdownEnd: 1 };
        const [thread] = await db.insert(documentAnnotationThreads).values({ companyId, issueId, documentId, documentKey,
          originalRevisionNumber: 1, currentRevisionNumber: 1, selectedText: "D", ...position,
          anchorSelector: { quote: { exact: "D", prefix: "", suffix: "ocument" }, position } }).returning();
        const [annotation] = await db.insert(documentAnnotationComments).values({ companyId, issueId, documentId,
          threadId: thread!.id, authorType: "user", authorUserId: f.userId, body }).returning();
        context.annotationCommentId = annotation!.id;
      }
      const preparation = createHeartbeatRunPreparation(db);
      const issue = await preparation.getIssueExecutionContext(companyId, issueId);
      const prepared = await prepareHeartbeatTaskContext(db, {
        run: { id: f.runId }, agent: f.agent, task: { issueRef: issue, issueContext: issue, context, taskSession: null },
        policy: { trustPreset: { kind: "standard" }, experimentalInstanceSettings: {}, recovering: false },
        services: { issuesSvc: issueService(db), getPinnedSkillTestContext: preparation.getPinnedSkillTestContext },
      });
      if (order !== "early") await f.register(value);
      const { paperclipWakePayload, safeWakeComments, safeWakeCommentContext, refreshProviderExcerpts } = prepared;
      const locals = await maskProviderInputAfterEnvironment(db, f.scope, context,
        { paperclipWakePayload, safeWakeComments, safeWakeCommentContext }, refreshProviderExcerpts);
      const snapshot = await preparedContextSnapshot(db, context, { ...f.scope, providerExcerpts: refreshProviderExcerpts?.sources });
      const [saved] = await db.update(heartbeatRuns).set({ contextSnapshot: runContextWithRedactionHistory(snapshot) })
        .where(eq(heartbeatRuns.id, f.runId)).returning();
      const { requests } = nativeCompletionRequestsWithSources(locals.safeWakeComments);
      const projections = JSON.stringify([context, locals, snapshot, requests, refreshProviderExcerpts]);
      const log = await logs.begin({ companyId, agentId: f.agent.id, runId: f.runId });
      await logs.append(log, { stream: "system", chunk: projections, ts: new Date().toISOString() });
      const summary = await logs.finalize(log);
      const logged = await logs.read(log, { limitBytes: summary.bytes! });
      const clear = (text: string) => ![first, last, value].some(part => text.includes(part));
      const preview = (wake: typeof paperclipWakePayload) => chat ? wake?.comments[0]?.body
        : wake?.documentReviewContext?.documents[0]?.threads[0]?.comments[0]?.body;
      const cut = expected.slice(0, limit);
      const full = (context.paperclipWakeComment as { body?: string } | undefined)?.body;
      if (growth) {
        for (const wake of [locals.paperclipWakePayload, context.paperclipWake, snapshot.paperclipWake] as typeof paperclipWakePayload[]) {
          const review = wake?.documentReviewContext;
          const field = chat ? wake?.comments[0] : review?.documents[0]?.threads[0]?.comments[0];
          expect.soft({ clipped: field?.bodyTruncated, fetch: wake?.fallbackFetchNeeded, truncated: wake?.truncated,
            review: chat || (review?.truncated && review.documents[0]?.truncated) }, name)
            .toEqual({ clipped: true, fetch: true, truncated: true, review: true });
        }
      }
      expect.soft({ leaks: !clear(projections) || !clear(JSON.stringify(saved)) || !clear(logged.content),
        local: preview(locals.paperclipWakePayload) === cut, wake: preview(context.paperclipWake as typeof paperclipWakePayload) === cut,
        stored: preview(snapshot.paperclipWake as typeof paperclipWakePayload) === cut,
        complete: !chat || (full === expected && full.startsWith(cut) && requests[0] === cut) }, `${seed} ${name}`)
        .toEqual({ leaks: false, local: true, wake: true, stored: true, complete: true });
    }
  }, 60_000);

  it("drops a refused assignment instruction without losing the masked excerpt when the snapshot copies the wake", async () => {
    const f = await task();
    const { db } = ctx;
    const value = `https://${randomUUID()}`;
    const tail = "x".repeat(3_978) + "https://example.test/keep";
    const [comment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId,
      authorUserId: f.userId, authorType: "user", body: value + tail }).returning();
    const context: Record<string, unknown> = { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_commented",
      source: "issue.comment", wakeCommentId: comment!.id, wakeCommentIds: [comment!.id] };
    const preparation = createHeartbeatRunPreparation(db);
    const issue = await preparation.getIssueExecutionContext(f.companyId, f.issueId);
    const { paperclipWakePayload, safeWakeComments, safeWakeCommentContext, refreshProviderExcerpts } = await prepareHeartbeatTaskContext(db, {
      run: { id: f.runId }, agent: f.agent, task: { issueRef: issue, issueContext: issue, context, taskSession: null },
      policy: { trustPreset: { kind: "standard" }, experimentalInstanceSettings: {}, recovering: false },
      services: { issuesSvc: issueService(db), getPinnedSkillTestContext: preparation.getPinnedSkillTestContext },
    });
    await f.register(value);
    await maskProviderInputAfterEnvironment(db, f.scope, context,
      { paperclipWakePayload, safeWakeComments, safeWakeCommentContext }, refreshProviderExcerpts);
    expect(context.executionContinuation).toBeTruthy();
    const ref = { stalledIssueId: randomUUID(), recoveryAction: { id: randomUUID() } };
    const instruction = { recoveryAction: { ...ref.recoveryAction, ownerType: "agent", cause: "project_access_denied" } };
    const live = { ...context, blockerStall: ref,
      paperclipWake: { ...context.paperclipWake as NonNullable<typeof paperclipWakePayload>, blockerStall: instruction } };
    const scope = { ...f.scope, providerExcerpts: refreshProviderExcerpts?.sources };
    const snapshot = await preparedContextSnapshot(db, live, scope);
    const sent = (await providerInputRedactor(db, scope))(live.paperclipWake);
    const [row] = await db.update(heartbeatRuns).set({ contextSnapshot: runContextWithRedactionHistory(snapshot) })
      .where(eq(heartbeatRuns.id, f.runId)).returning();
    const stored = row!.contextSnapshot!;
    const wake = stored.paperclipWake as NonNullable<typeof paperclipWakePayload>;
    const full = REDACTED_EVENT_VALUE + tail;
    const intact = (copy: Pick<typeof wake, "comments" | "truncated" | "fallbackFetchNeeded">) =>
      copy.comments[0]?.body === full.slice(0, 4_000) &&
      copy.comments[0]?.bodyTruncated === true && copy.truncated && copy.fallbackFetchNeeded;
    expect({ omitted: wake.blockerStall === null, live: live.paperclipWake.blockerStall === instruction,
      ref: stored.blockerStall, masked: !JSON.stringify([stored, sent]).includes(value), sent: intact(sent), saved: intact(wake),
      complete: (stored.paperclipWakeComment as { body: string }).body === full })
      .toEqual({ omitted: true, live: true, ref, masked: true, sent: true, saved: true, complete: true });
  });

  it("masks both edges of history before inserting the omission marker", async () => {
    const f = await task();
    const value = `Z${randomUUID()}Q`;
    await f.register(value);
    const body = `${"x".repeat(2_890)}${value}${"y".repeat(800)}${value}${"w".repeat(896)}`;
    // Use one explicit cutoff rather than comparing a microsecond DB timestamp with a millisecond JS clock.
    const before = new Date();
    await ctx.db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorUserId: f.userId, body, createdAt: before });
    const handoff = await buildNativeSessionHandoff({ db: ctx.db, ...f.scope, agentId: f.agent.id, before });
    expect({ clipped: handoff?.includes("[content omitted]"), left: handoff?.includes("xxZ"), right: handoff?.includes("Qww"),
      kept: handoff?.includes("w".repeat(896)) }).toEqual({ clipped: true, left: false, right: false, kept: true });
  });

  it("masks the addressed prompt, annotation, summary and review excerpts before their distinct cuts", async () => {
    const f = await task();
    const { companyId, issueId } = f;
    const { db } = ctx;
    const value = `Z${randomUUID()}`;
    await f.register(value);
    const crossing = (limit: number) => `${"x".repeat(limit - 3)}${value} after`;
    const [other] = await db.insert(agents).values({ companyId, name: "Reviewer", adapterType: "paperclip_runner" }).returning();
    const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, addresseeAgentId: other!.id,
      kind: "ask_user_questions", title: crossing(1_000), continuationPolicy: "none", payload: { version: 1, questions: [] } }).returning();
    let annotationCommentId: string | undefined;
    for (const documentKey of ["plan", "notes"]) {
      const [doc] = await db.insert(documents).values({ companyId, latestBody: "Document" }).returning();
      const documentId = doc!.id;
      await db.insert(issueDocuments).values({ companyId, issueId, documentId, key: documentKey });
      const position = { normalizedStart: 0, normalizedEnd: 1, markdownStart: 0, markdownEnd: 1 };
      const [thread] = await db.insert(documentAnnotationThreads).values({ companyId, issueId, documentId, documentKey,
        originalRevisionNumber: 1, currentRevisionNumber: 1, selectedText: crossing(500), ...position,
        anchorSelector: { quote: { exact: "D", prefix: "", suffix: "ocument" }, position } }).returning();
      const [comment] = await db.insert(documentAnnotationComments).values({ companyId, issueId, documentId,
        threadId: thread!.id, authorType: "user", authorUserId: f.userId,
        body: crossing(1_200).padEnd(3_997, "x") + value }).returning();
      annotationCommentId = comment!.id;
    }
    const wake = await buildPaperclipWakePayload({ db, companyId, runId: f.runId, agentId: other!.id,
      contextSnapshot: { issueId, wakeReason: "interaction_pending", interactionId: card!.id, annotationCommentId },
      continuationSummary: { key: "summary", title: "Summary", body: crossing(4_000), updatedAt: new Date() } });
    const safe = (text?: string | null) => Boolean(text?.startsWith("xxx") && !text.includes("xxZ"));
    const review = (thread?: { selectedText: string; comments: { body: string }[] }) =>
      safe(thread?.selectedText) && safe(thread?.comments[0]?.body);
    expect({ prompt: safe(wake?.addressedInteraction?.prompt), annotation: safe(wake?.annotationDeltas[0]?.body),
      summary: safe(wake?.continuationSummary?.body), plan: review(wake?.planReviewContext?.threads[0]),
      notes: review(wake?.documentReviewContext?.documents[0]?.threads[0]) })
      .toEqual({ prompt: true, annotation: true, summary: true, plan: true, notes: true });
  });

  it.each([1, 2, 3, 4, 5, 6, 7])("masks the exact repeated prefix at a %i-character cut before and after registration", async cut => {
    const { db } = ctx;
    for (const late of [false, true]) {
      const f = await task(true);
      const value = `ZZZZZZZ${randomUUID()}`;
      const lead = "x".repeat(boardChatLimit - cut - 2) + "ZZ";
      const expected = lead + REDACTED_EVENT_VALUE.slice(0, cut);
      const sessionLead = "y".repeat(12_000 - cut - 2) + "ZZ";
      const sessionText = sessionLead + value + " keep the ending";
      const [comment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId,
        authorUserId: f.userId, authorType: "user", body: `${lead}${value} keep the ending` }).returning();
      if (!late) await f.register(value);
      const context: Record<string, unknown> = { issueId: f.issueId, taskId: f.issueId, conversationMode: true,
        wakeReason: "issue_commented", source: "issue.comment", wakeCommentId: comment!.id, wakeCommentIds: [comment!.id],
        paperclipAgentMessage: { text: sessionText, untrustedToolResults: [{ resultSummary: sessionText }] } };
      const preparation = createHeartbeatRunPreparation(db);
      const issue = await preparation.getIssueExecutionContext(f.companyId, f.issueId);
      const prepared = await prepareHeartbeatTaskContext(db, {
        run: { id: f.runId }, agent: f.agent, task: { issueRef: issue, issueContext: issue, context, taskSession: null },
        policy: { trustPreset: { kind: "standard" }, experimentalInstanceSettings: {}, recovering: false },
        services: { issuesSvc: issueService(db), getPinnedSkillTestContext: preparation.getPinnedSkillTestContext },
      });
      if (late) await f.register(value);
      const { paperclipWakePayload, safeWakeComments, safeWakeCommentContext, refreshProviderExcerpts } = prepared;
      const locals = await maskProviderInputAfterEnvironment(db, f.scope, context,
        { paperclipWakePayload, safeWakeComments, safeWakeCommentContext }, refreshProviderExcerpts);
      const { requests } = nativeCompletionRequestsWithSources(locals.safeWakeComments);
      const full = (context.paperclipWakeComment as { body: string }).body;
      const preview = String(locals.paperclipWakePayload?.comments[0]?.body);
      const session = locals.paperclipWakePayload?.agentMessage;
      const expectedSession = sessionLead + REDACTED_EVENT_VALUE.slice(0, cut);
      expect.soft({ late, clipped: locals.paperclipWakePayload?.comments[0]?.bodyTruncated,
        full: full === lead + REDACTED_EVENT_VALUE + " keep the ending", exact: preview === expected,
        requirement: requests.length === 1 && requests[0] === expected,
        message: session?.text === expectedSession, result: session?.untrustedToolResults?.[0]?.resultSummary === expectedSession,
        fragment: JSON.stringify([context, requests]).includes(lead + value[0]) })
        .toEqual({ late, clipped: true, full: true, exact: true, requirement: true, message: true, result: true, fragment: false });
    }
  });
});
