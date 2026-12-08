// Cross-tree composed turn gate. Run from the checkout containing this script:
// node server/scripts/check-native-command-carry.mjs BASE_ROOT CLEANED_ROOT OUT
// Each tree needs its own workspace dependencies and server/node_modules/.bin/tsx.
// This proves runtime composition and journal admission, not DB claims or provider dispatch.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { execFileSync, spawnSync } from "node:child_process";
import { accessSync, constants, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const baseSha = "d5bc03d87274d58dc552f421ae31b1bfbac89c87";
const scriptPath = "server/scripts/check-native-command-carry.mjs";
const modes = ["fresh-bootstrap", "retained-turn-start", "failed-resume-bootstrap"];
const turnLimit = 500_000;
const journalLimit = 522_240; // DurablePrpControlPlane's separate serialized-command ceiling.
const load = (root, path) => import(pathToFileURL(join(root, path)).href);
const hash = value => createHash("sha256").update(value).digest("hex");
const bytes = value => Buffer.byteLength(value, "utf8");
const messageBody = ({ id, body }) => ({ id, body });

function makeFixture() {
  const messages = ["Original words", "Already read words", 'New request: preserve "quotes", 日本語, 🦖, $& $\' $` $$, and all answers.'].map((body, i) => ({
    id: `comment-${i}`, body, authorType: "user", authorId: "board", createdByRunId: null,
    createdAt: "2026-01-01T00:00:00Z", updatedAt: "2026-01-01T00:00:00Z", deleted: false, sourceTrust: null,
  }));
  const answer = { id: "answer-current", kind: "ask_user_questions", status: "answered", resolvedByUserId: "board",
    resolvedAt: "2026-01-03T00:00:00Z", result: { choice: 'Keep "both" 日本語 🦖' } };
  const continuation = { version: 1, companyId: "company", issueId: "task", objective: "Preserve the request.",
    trigger: { reason: "issue_commented", interactionId: null, sourceRunId: null }, originCommentIds: [messages[2].id], messages,
    resumeDelta: { baseRunId: "previous-run", messages: [messages[2]] }, humanResponses: [answer], interactionOutcomes: [],
    completedActions: [{ runId: "previous-run", receiptId: "saved-receipt", operationId: "POST /api/issues/{id}/comments",
      result: { ok: true, status: 201, data: { comment: { id: "saved-comment", issueId: "task", body: "r".repeat(465_000) } } } }],
    completedWork: null, unresolvedInteractionIds: [], coverage: { kind: "full_task_history", throughCommentId: messages[2].id, summaryThroughCommentId: null } };
  return { input: { companyId: "company", runId: "run-carry", agentId: "agent", provider: "pi_rpc", normalizedSessionId: "session-carry",
    issue: { id: "task", identifier: "CARRY-1", title: "Preserve the request", description: "Same task description.", workMode: "standard" },
    taskPrompt: 'Task assignment: preserve "quotes", 日本語 and 🦖.\nSame task description.',
    initialCommunicationGuidance: "Carry the current request forward.",
    workspace: { id: "workspace", cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
    wakePayload: { reason: "issue_commented", commentIds: [messages[2].id], interactionId: answer.id, executionContinuation: continuation },
    continuationReadState: { nativeSessionId: "session-carry", providerSessionId: "provider-carry", lastRunAt: "2026-01-02T00:00:00Z",
      readCommentIds: messages.slice(0, 2).map(message => message.id) },
    completionContract: { id: "contract", sha256: "a".repeat(64), schemaVersion: "paperclip.run-result.v1",
      contract: { revision: "1", objective: "Preserve", criteria: [{ id: "output", requirement: "Preserve the whole input." }] } } },
    queued: [{ id: "00000000-0000-4000-8000-000000000001", body: 'Whole person input: "quoted" 日本語 🦖 $& $\' $` $$. END OF QUEUED PERSON INPUT', createdAt: "2026-01-03T00:01:00.000Z" },
      { id: "00000000-0000-4000-8000-000000000002", kind: "interaction", body: 'Queued answer: keep "both" 🦖.', createdAt: "2026-01-03T00:02:00.000Z" }],
    attachments: 'Attachments staged for this turn:\n{"filename":"résumé.txt","path":"/workspace/input.txt"}',
    handoff: { issueId: "task", generation: 1, omittedEntriesAtLeast: 0,
      entries: [{ kind: "message", id: "history-1", body: "Earlier read direction, uncut." }] } };
}

function assertCarriedInput(command, fixture, mode, attachmentPrompt, fitted) {
  const { schema, task, events, completionContract } = JSON.parse(JSON.parse(command).payload.text);
  const retained = mode === "retained-turn-start";
  assert.equal(schema, retained ? "paperclip.native-continuation.v1" : "paperclip.native-model-envelope.v3");
  const parts = (task?.prompt ?? events).split(`\n\n${attachmentPrompt}\n\n`);
  assert.equal(parts.length, 2, "the whole attachment addition must occur exactly once before the queue");
  const [contextText, queueText] = parts;
  const queue = queueText.split("\n\n").slice(1).map((block, i) => {
    const match = /^\[Message (\d+) of (\d+) · (comment|interaction) (\S+) · (\S+)\]\n([\s\S]+)$/.exec(block);
    assert(match, "queued message header and full body must survive");
    const [, ordinal, total, kind, id, createdAt, body] = match;
    assert.equal(Number(ordinal), i + 1);
    assert.equal(Number(total), fixture.queued.length);
    return { id, kind, createdAt, body };
  });
  assert.deepEqual(queue, fixture.queued.map(message => ({ kind: "comment", ...message })));

  const continuation = fixture.input.wakePayload.executionContinuation;
  // The delta is plain JSON; a bootstrap carries fenced request and evidence JSON.
  const blocks = retained ? [JSON.parse(contextText)] : [...contextText.matchAll(/^(`{3,})text\n(\{[^\n]+\})\n\1$/gm)].map(match => JSON.parse(match[2]));
  const request = blocks.find(block => Array.isArray(block.messages));
  assert(request, "current request was not rendered");
  const messages = request.messages.map(messageBody);
  assert.deepEqual(messages, (retained ? continuation.resumeDelta.messages : continuation.messages).map(messageBody));
  assert.deepEqual(request.humanResponses, continuation.humanResponses);
  if (!retained) {
    assert(contextText.includes(fixture.input.taskPrompt), "whole assignment must survive");
    assert(contextText.includes(fixture.input.initialCommunicationGuidance), "initial guidance must survive");
    assert.deepEqual(completionContract, fixture.input.completionContract.contract);
    const handoffLine = contextText.split("\n").find(line => line.startsWith('{"schema":"paperclip.native-session-handoff.v1",'));
    assert(handoffLine, "missing fresh handoff");
    assert.deepEqual(JSON.parse(handoffLine).entries.map(messageBody), fixture.handoff.entries.map(messageBody));
    const [expected] = continuation.completedActions;
    const receipts = blocks.find(block => Array.isArray(block.completedActions))?.completedActions;
    assert.equal(receipts?.length, 1, "the same completed action must remain addressable");
    const [{ receiptId, operationId, result }] = receipts;
    assert.equal(receiptId, expected.receiptId);
    assert.equal(operationId, expected.operationId);
    if (fitted) {
      assert.equal(result.resultOmittedForSize, true);
      assert.equal(result.resultSha256, `sha256:${hash(JSON.stringify(expected.result))}`);
      assert.deepEqual(result.data.comment, { id: "saved-comment", issueId: "task" });
      assert.equal(result.status, expected.result.status);
    } else {
      assert.deepEqual(result, expected.result, "optional evidence must stay whole at or below the limit");
    }
  }
}

async function compareMode(root, label, mode, fixture, out) {
  const { nativeRuntimeContextFixture } = await load(root, "server/src/services/native-runtime/runtime-context.test-fixture.ts");
  const { buildNativeExecutionInput, fitComposedNativeTurn } = await load(root, "server/src/services/native-runtime/native-execution-input.ts");
  const { renderFirstTurnQueuedInput } = await load(root, "server/src/services/native-runtime/first-turn-queued-input.ts");
  const { renderNativeSessionHandoff } = await load(root, "server/src/services/native-runtime/native-session-handoff.ts");
  const { executeNativeSession } = await load(root, "packages/paperclip-runner/src/native-session-runtime.ts");
  const { nativeTaskConstraints } = await load(root, "packages/paperclip-runner/src/backends/runtime-context.ts");
  const { PROVIDER_STATE_INCOMPATIBLE } = await load(root, "packages/paperclip-runner/src/contracts/harness-driver.ts");
  const { DurablePrpControlPlane } = await load(root, "packages/paperclip-runner/src/control-plane/durable-prp-control-plane.ts");
  const { guardNativeTurnCommands, withComposedNativeTurnBudget, nativeContinuationReadState,
    NATIVE_TURN_COMMAND_MAX_BYTES: limit, NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND: refusalCode } =
    await load(root, "server/src/services/native-runtime/native-turn-budget.ts");
  assert.equal(limit, turnLimit);
  const retained = mode === "retained-turn-start";
  const failedResume = mode === "failed-resume-bootstrap";
  const startedFromCheckpoint = retained || failedResume;
  const wakePayload = fixture.input.wakePayload;

  async function capture(padding) {
    const execution = buildNativeExecutionInput({ ...fixture.input, runtimeContext: nativeRuntimeContextFixture(), resumedSession: startedFromCheckpoint,
      ...(startedFromCheckpoint ? { previousTurn: { runId: "previous-run", task: fixture.input.issue } } : {}) });
    if (startedFromCheckpoint) assert(execution.continuationPrompt, "the saved provider must be eligible for a real delta");
    // Replacement requires a non-preconfigured home and an opted-in checkpoint.
    if (failedResume) assert.notEqual(execution.homeMode, "preconfigured");
    const { runId, companyId, issueId, agentId } = execution.binding;
    const identity = { runId, companyId, issueId, agentId, sessionId: execution.session.normalizedSessionId };
    const checkpoint = { backendKind: "carry", sessionId: "driver-carry", identity,
      providerSessionId: "provider-carry", providerRecoveryPolicy: "allow_replacement_after_resume_failure",
      cursor: "0", activeTurnId: null, pendingRuntimeRequests: [], lineage: [] };
    const constraints = nativeTaskConstraints(execution);
    const directory = mkdtempSync(join(tmpdir(), "native-command-carry-"));
    const authority = state => new DurablePrpControlPlane({ stateDirectory: join(directory, state),
      identity: { runnerInstanceId: "runner-carry", environmentLeaseId: "lease-carry", runId,
        normalizedSessionId: identity.sessionId, turnId: "turn-carry", itemId: issueId },
      expectedRunnerVersion: "0.3.0", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
    let rawCore, core;
    try {
      // Two actual journals: the raw witness has no guard, the admission uses it.
      rawCore = authority("raw");
      core = authority("admission");
      guardNativeTurnCommands(core);
      let raw, admitted, measured, fittedBytes, handoff = "", attachmentPrompt = "", queuedInput;
      const calls = [];
      const captured = new Error("carry-captured-command");
      const session = snapshot => ({ identity: () => identity,
        async capabilities() { return { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true }; },
        async *events() {}, async result() { return null; }, async snapshot() { return snapshot; }, async close() {},
        async startTurn(turn) {
          assert.equal(Boolean(turn.continuation), retained);
          // Fix inputs, not serialized output. This is the stock minimal
          // non-compaction turn.start payload; no driver or provider is called.
          const Clock = globalThis.Date;
          globalThis.Date = class extends Clock { constructor(...args) { super(...(args.length ? args : ["2026-01-04T00:00:00.000Z"])); } };
          try {
            const payload = { text: turn.message.text, turnId: "turn-carry" };
            raw = JSON.stringify(rawCore.queueCommand("turn.start", payload, "command-carry"));
            assert(bytes(raw) <= journalLimit, "raw witness must fit the stock journal before testing the guard");
            admitted = JSON.stringify(core.queueCommand("turn.start", payload, "command-carry"));
          } finally { globalThis.Date = Clock; }
          throw captured;
        },
      });
      const retainedSession = session(checkpoint);
      const fresh = session({ ...checkpoint, sessionId: "driver-fresh", providerSessionId: "provider-fresh" });
      const attachment = fixture.attachments + "\nSynthetic threshold padding: " + "x".repeat(padding);
      let rejected = false;
      await assert.rejects(withComposedNativeTurnBudget(runId, () => queuedInput !== undefined, (payload, measure) => {
        assert.equal(measured, undefined, "the startup payload is fitted at most once");
        measured = measure(payload);
        const resumed = startedFromCheckpoint && !calls.includes("replace") && !handoff;
        const result = fitComposedNativeTurn(payload, measure, {
          execution, wakePayload, resumed, handoff, attachmentPrompt, queuedInput,
          readState: nativeContinuationReadState(fixture.input.continuationReadState,
            resumed ? { nativeSessionId: identity.sessionId, providerSessionId: checkpoint.providerSessionId } : null),
        });
        if (result) fittedBytes = measure(result);
        return result;
      }, () => executeNativeSession({ input: execution, persistedSession: startedFromCheckpoint ? checkpoint : undefined,
        backend: { preparedTaskConstraints: constraints,
          async descriptor() { return { kind: "carry", name: "carry", version: "1", capabilities: await fresh.capabilities(),
            runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } }; },
          async openSession() { calls.push("open"); return fresh; },
          async openReplacementSession(_input, saved) {
            assert.equal(saved.providerSessionId, checkpoint.providerSessionId);
            calls.push("replace");
            return fresh;
          },
          async recoverSession(saved) {
            calls.push("recover");
            assert.equal(saved.providerSessionId, checkpoint.providerSessionId);
            return failedResume ? { recovered: false, failureClass: PROVIDER_STATE_INCOMPATIBLE,
              resumeStateUnavailable: true, reason: "fixture provider history missing" } : { recovered: true, session: retainedSession };
          } },
        controlPlane: { async openRun() {}, async checkpointSession() {}, async completeRun() {},
          async appendEvent(event) { return { cursor: event.sourceSeq, highestContiguousSourceSeq: event.sourceSeq, disposition: "committed" }; },
          async replayEvents() { return { events: [], highestContiguousSourceSeq: 0 }; } },
        getFreshSessionHandoff: async () => (handoff = renderNativeSessionHandoff(fixture.handoff)),
        prepareWakeAttachmentPrompt: async () => (attachmentPrompt = attachment),
        getFirstTurnQueuedInput: async () => (queuedInput = renderFirstTurnQueuedInput(fixture.queued.map(message => ({
          ...message, createdAt: new Date(message.createdAt),
        })))),
        runnerInstanceId: "runner-carry", controlPlaneInstanceId: "controller-carry",
      })), error => {
        if (error === captured) return true;
        if (error.code !== refusalCode) return false;
        rejected = true;
        return true;
      });
      assert.deepEqual(calls, retained ? ["recover"] : failedResume ? ["recover", "replace"] : ["open"]);
      assert.equal(Boolean(handoff), !retained);
      assert(raw, "runtime must reach turn.start");
      for (const [journal, command] of [[rawCore, raw], [core, admitted]]) {
        const stored = readFileSync(journal.store.path, "utf8");
        assert.equal(JSON.parse(stored).commands.length, command ? 1 : 0);
        if (command) assert(stored.includes(command), "the exact command bytes must occur in the durable journal");
      }
      assert.equal(rejected, !admitted);
      assertCarriedInput(raw, fixture, mode, attachment, false);
      if (admitted && admitted !== raw) assertCarriedInput(admitted, fixture, mode, attachment, true);
      return { raw, admitted, measured, fittedBytes };
    } finally {
      try { await Promise.all([core?.stop(), rawCore?.stop()]); }
      finally { rmSync(directory, { recursive: true, force: true }); }
    }
  }

  const small = await capture(0);
  assert.equal(small.admitted, small.raw);
  assert.equal(small.measured, undefined);
  // Vary only an ASCII suffix. Learn the guard's full-shell measurement with
  // a probe above the guard limit, but below the stock journal limit.
  const probePadding = limit - bytes(small.raw) + 256;
  assert(probePadding > 256 && bytes(small.raw) + probePadding <= journalLimit);
  const probe = await capture(probePadding);
  assert.equal(bytes(probe.raw) - bytes(small.raw), probePadding);
  assert(probe.measured > limit && probe.measured >= bytes(probe.raw), "probe must cross the whole-command guard");
  const atPadding = probePadding - (probe.measured - limit);
  assert(atPadding >= 0 && atPadding + 1 <= probePadding);
  const at = await capture(atPadding);
  const over = await capture(atPadding + 1);
  assert.equal(bytes(over.raw), bytes(at.raw) + 1);
  assert.equal(over.measured, limit + 1, "the guard must see exactly one byte over the limit");
  assert.equal(at.measured, undefined, "exactly at the guard limit must not call the fitter");
  assert.equal(at.admitted, at.raw, "at-limit command must be admitted byte-for-byte");
  if (retained) {
    assert.equal(over.admitted, undefined, "an oversized protected delta must not reach the journal");
    assert.equal(over.fittedBytes, undefined);
  } else {
    assert(over.admitted && over.admitted !== over.raw && over.fittedBytes <= limit, "an oversized bootstrap must fit by shortening optional evidence");
    assert(bytes(over.admitted) <= limit);
  }
  const prefix = join(out, `${label}-${mode}`);
  writeFileSync(`${prefix}-at-limit.command.json`, at.admitted);
  writeFileSync(`${prefix}-over-limit.raw-command.json`, over.raw);
  if (!retained) writeFileSync(`${prefix}-over-limit.command.json`, over.admitted);
}

if (process.argv[2] === "--child") {
  const [, , , root, label, mode, fixtureFile, out] = process.argv;
  await compareMode(root, label, mode, JSON.parse(readFileSync(fixtureFile, "utf8")), out);
} else {
  const [, , base, cleaned, output] = process.argv;
  assert(base && cleaned && output, `usage: node ${scriptPath} BASE_ROOT CLEANED_ROOT OUT`);
  const roots = { base: realpathSync(base), cleaned: realpathSync(cleaned) };
  assert.notEqual(roots.base, roots.cleaned, "use separate baseline and cleaned checkouts");
  const git = (root, ...args) => execFileSync("git", ["--no-optional-locks", "-C", root, ...args], { encoding: "utf8" }).trim();
  const revision = root => ({ sha: git(root, "rev-parse", "HEAD"), trackedChanges: git(root, "status", "--porcelain", "--untracked-files=no", "--", ".", `:(exclude)${scriptPath}`) });
  const baseline = revision(roots.base), candidate = revision(roots.cleaned);
  assert.equal(baseline.sha, baseSha);
  assert.equal(baseline.trackedChanges, "", "baseline product files must match d5bc");
  const tsx = root => join(root, "server/node_modules/.bin/tsx");
  for (const root of Object.values(roots)) accessSync(tsx(root), constants.X_OK);
  const out = resolve(output);
  mkdirSync(out, { recursive: true, mode: 0o700 });
  assert.equal(readdirSync(out).length, 0, "use a new empty output directory");
  const fixtureFile = join(out, "fixture.json");
  writeFileSync(fixtureFile, JSON.stringify(makeFixture()));
  const rows = [];
  for (const mode of modes) {
    for (const [label, root] of Object.entries(roots)) {
      const result = spawnSync(tsx(root),
        [fileURLToPath(import.meta.url), "--child", root, label, mode, fixtureFile, out], { cwd: root, encoding: "utf8" });
      assert.equal(result.status, 0, `${label}/${mode}: ${result.error ?? ""}\n${result.stderr}\n${result.stdout}`);
    }
    const compare = (suffix, expected = true) => {
      const path = label => join(out, `${label}-${mode}-${suffix}.json`);
      if (!expected) {
        assert(!existsSync(path("base")) && !existsSync(path("cleaned")), `${mode}: neither journal may admit the oversized delta`);
        return null;
      }
      const before = readFileSync(path("base")), after = readFileSync(path("cleaned"));
      assert(before.equals(after), `${mode}: ${suffix} bytes differ (${hash(before)} vs ${hash(after)})`);
      return { bytes: before.length, sha256: hash(before) };
    };
    rows.push({ mode, atLimit: compare("at-limit.command"), overLimitRaw: compare("over-limit.raw-command"),
      overLimitAdmitted: compare("over-limit.command", mode !== "retained-turn-start") });
  }
  const result = JSON.stringify({ baseline, candidate, turnLimit, journalLimit, rows }, null, 2);
  writeFileSync(join(out, "result.json"), result);
  console.log(result);
}
