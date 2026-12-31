import { randomUUID } from "node:crypto";
import { mkdir, readFile, realpath, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { registerHooks } from "node:module";
import type { AddressInfo } from "node:net";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { and, eq } from "drizzle-orm";
import { expect, vi } from "vitest";
import { agents, companies, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, toolInvocations } from "@paperclipai/db";
import { createGitHubHarness } from "../../__tests__/chat-channels/github-harness.js";
import { createGitHubReviewHarness } from "../../__tests__/chat-channels/github-review-harness.js";
import { createChatChannelHarness } from "../../__tests__/chat-channels/harness.js";
import { describeEmbeddedPostgres, makeMessage, makeThread } from "../../__tests__/chat-channels/providers.js";
import { createIsolatedTestHome } from "../../__tests__/helpers/isolated-test-home.js";
import { fakeCodexAppServer, realProcessIt, stopOwnedProcessGroup, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { runnerPrpWebSocketInternals, setupRunnerPrpWebSocketServer } from "../../realtime/runner-prp-ws.js";
import { parseNativeExecutionInput, resolveCodexCommand } from "../../vendor/paperclip-runner/index.js";
import { heartbeatService } from "../heartbeat.js";
import { createRunOutputSecretStore } from "../run-secret-redaction.js";
import { createToolGatewayService } from "../tool-gateway.js";
import { registerAssignedMcpGateway } from "./assigned-mcp-tools.js";
import { detachNativeSessionsForRestart, scopedRunnerdStateRoot } from "./native-session-executor.js";

type ProviderRequest = { method: string; params?: { threadId?: string; input?: { type: string; text: string }[] } };

// The runner prefers the installed Codex package over PATH. Give it a private package
// containing only the external test executable, without replacing the runner's resolver.
async function installProvider(home: string) {
  const manifest = join(home, "package.json");
  const command = join(home, "bin", "codex");
  const requests = join(home, "requests.jsonl");
  const result = join(home, "result.json");
  const calls = join(home, "calls.log");
  await mkdir(join(home, "bin"));
  await writeFile(manifest, JSON.stringify({ name: "@openai/codex", bin: { codex: "bin/codex" } }));
  const args = [fakeCodexAppServer, "--state-file", join(home, "state.json"), "--request-log", requests,
    "--call-log", calls, "--record-process-start", "--linger-after-turn-start", "--resume-chat-result-file", result];
  const quote = (s: string) => `'${s.replaceAll("'", "'\\''")}'`;
  await writeFile(command, `#!/bin/sh\nexec ${args.map(quote).join(" ")}\n`, { mode: 0o700 });
  const hooks = registerHooks({
    resolve(specifier, context, next) {
      return specifier === "@openai/codex/package.json"
        ? { shortCircuit: true, url: pathToFileURL(manifest).href }
        : next(specifier, context);
    },
  });
  return {
    command, result, calls, close: () => hooks.deregister(),
    requests: async () => (await readFile(requests, "utf8")).trim().split("\n").map(line => JSON.parse(line) as ProviderRequest),
  };
}

describeEmbeddedPostgres("GitHub review opening across a controller restart", () => {
  const h = createChatChannelHarness();
  const { toolReplyFixture } = createGitHubReviewHarness(h, createGitHubHarness(h));

  for (const [after, steered, statusWake] of [
    ["", false, false],
    [", after a GitHub follow-up was accepted into it", true, false],
    [", after an accepted follow-up and a status wake that joined it", true, true],
  ] as const) realProcessIt(`finishes the submitted review turn through heartbeat recovery without reading GitHub again${after}`, async () => {
    const db = h.db;
    const f = await toolReplyFixture("github:paperclipai/paperclip:418");
    const { companyId, agentId } = f.session;
    const registered = `registered-${randomUUID()}`;
    await createRunOutputSecretStore(db).registerAll(companyId, f.run.id, [registered]);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.run.id));
    const user = { id: 42, login: "reviewer", type: "User" };
    const repo = { id: 97531, full_name: "paperclipai/paperclip" };
    const comments = [{ id: 9001, user, body: `Original note quoting ${registered}.`,
      created_at: "2026-12-18T20:01:00Z", updated_at: "2026-12-18T20:01:00Z" }];
    const github: string[] = [];
    f.setSupplementalProviderFetch(async request => {
      const { pathname } = new URL(String(request));
      github.push(pathname);
      if (pathname.endsWith("/pulls/418")) return Response.json({
        number: 418, title: "Review this change", state: "open", merged: false, draft: true, body: "A change.", user, labels: [],
        head: { sha: "b".repeat(40), ref: "feature", repo }, base: { sha: "a".repeat(40), ref: "main", repo },
        changed_files: 1, additions: 1, deletions: 0, commits: 1, comments: comments.length,
      });
      if (pathname.endsWith("/pulls/418/files")) return Response.json([{ filename: "a.ts", status: "modified", additions: 1, deletions: 0 }]);
      if (pathname.endsWith("/issues/418/comments")) return Response.json(comments);
      return undefined;
    });

    const { home, cleanup } = createIsolatedTestHome();
    const server = createServer();
    const provider = await installProvider(home);
    let heartbeat: ReturnType<typeof heartbeatService> | undefined;
    let activeRunId: string | undefined;
    try {
      expect(resolveCodexCommand()).toBe(await realpath(provider.command));
      const cwd = join(home, "workspace"), codexHome = join(home, "codex-home");
      await Promise.all([mkdir(cwd), mkdir(codexHome), mkdir(join(home, "instances", "review-restart"), { recursive: true })]);
      vi.stubEnv("PAPERCLIP_HOME", home);
      vi.stubEnv("PAPERCLIP_INSTANCE_ID", "review-restart");
      vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
      vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(home, "runner-state"));
      await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
      vi.stubEnv("PAPERCLIP_API_URL", `http://127.0.0.1:${(server.address() as AddressInfo).port}`);
      setupRunnerPrpWebSocketServer(server);
      vi.stubGlobal("fetch", f.providerFetch);
      registerAssignedMcpGateway(db, createToolGatewayService(db));
      await db.update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, companyId));
      await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: {
        provider: "codex", model: "gpt-5.6-sol", cwd, lifecycleMode: "per_turn", codexPermissionMode: "never", timeoutSec: 60,
        env: { CODEX_HOME: codexHome, OPENAI_API_KEY: "", CODEX_API_KEY: "" },
      }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));
      heartbeat = heartbeatService(db, { runtimeEnv: {} });
      // As a chat wake is admitted: bound to its conversation, so a follow-up there can enter the active turn.
      const context = { ...structuredClone(f.run.contextSnapshot!), chatConversationId: f.conversation.id };
      const wake = await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        payload: context, contextSnapshot: context, requestedByActorType: "user", requestedByActorId: "owner-user" });
      expect(wake).not.toBeNull();
      const id = wake!.id;
      activeRunId = id;
      const run = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)))[0]!;
      const events = () => db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, id)).orderBy(heartbeatRunEvents.seq);
      const reads = () => db.select().from(toolInvocations).where(and(eq(toolInvocations.runId, id),
        eq(toolInvocations.upstreamToolName, "read_pull_request"))).orderBy(toolInvocations.id);
      await waitForCondition("the runner to checkpoint the active provider turn", async () => {
        const current = await run();
        if (current.finishedAt) throw new Error(`Run ended before submission: ${current.status} ${current.errorCode}`);
        const checkpoint = current.runnerProfileJson?.sessionCheckpoint as { activeTurnId?: string } | undefined;
        if (!checkpoint?.activeTurnId || !current.processPid) return false;
        return (await events()).some(event => event.eventType === "turn.started");
      }, 45_000);
      const submitted = await run();
      expect(submitted).toMatchObject({ status: "running", runtimeMode: "native" });
      const input = parseNativeExecutionInput(submitted.runnerProfileJson!.nativeExecutionInput);
      const calls = await reads();
      expect(calls.map(call => call.status)).toEqual(["succeeded", "succeeded", "succeeded"]);
      const firstReads = [...github];
      expect(firstReads).toEqual(expect.arrayContaining([
        "/repos/paperclipai/paperclip/pulls/418",
        "/repos/paperclipai/paperclip/pulls/418/files",
        "/repos/paperclipai/paperclip/issues/418/comments",
      ]));
      const first = await provider.requests();
      const starts = first.filter(request => request.method === "turn/start");
      expect(starts).toHaveLength(1);
      const turn = starts[0]!.params!;
      expect(turn.threadId).toBeTruthy();
      const envelope = JSON.parse(turn.input!.find(item => item.type === "text")!.text);
      // Take the whole fenced section from the wire, not from the saved wake.
      const opening = /^## GitHub pull request,.*?^```$/ms.exec(envelope.task.prompt)?.[0];
      expect(opening).toContain("Original note quoting ***REDACTED***.");
      expect(submitted.contextSnapshot!.paperclipWake).toMatchObject({ githubReviewOpening: opening });
      expect(input.task.prompt).toContain(opening);
      expect(JSON.stringify([submitted, first])).not.toContain(registered);

      if (steered) {
        // The follow-up arrives as GitHub delivers it, and the real heartbeat and runner take it into the active turn.
        const live = heartbeat;
        f.wakeup.mockImplementation((target, options) => live.wakeup(target, options));
        await h.deliverMessage({ callbacks: f.callbacks, endpointId: f.endpoint.id, provider: "github", trigger: "mention",
          thread: makeThread({ channelId: "paperclipai/paperclip", id: "github:paperclipai/paperclip:418" }).thread,
          message: makeMessage({ id: "41802", text: "Also check the tests.", userId: "42", userName: "octocat", mentioned: true }) });
        await waitForCondition("the follow-up to be accepted into the active turn", async () =>
          Object.keys((await run()).resultJson?.queuedSteeringAcknowledgements ?? {}).length === 1, 20_000);
      }
      if (statusWake) {
        // As the status decision committer wakes the assignee when an earlier run of the task settles.
        const joined = await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_status_changed",
          payload: { issueId: f.conversation.issueId, mutation: "native_status_decision" }, requestedByActorType: "system",
          contextSnapshot: { issueId: f.conversation.issueId, source: "native_status_decision", statusDecisionSource: "native_status_decision" } });
        expect(joined?.id).toBe(id);
      }
      const steers = (await provider.requests()).filter(request => request.method === "turn/steer");
      expect(steers).toHaveLength(steered ? 1 : 0);
      const wakeCommentIds = (await run()).contextSnapshot!.wakeCommentIds;
      expect(wakeCommentIds).toHaveLength(steered ? 2 : 1);
      // Admitting the follow-up makes its own GitHub requests; recovery must add none.
      const readsBeforeRestart = [...github];

      // No synthetic checkpoint or events: detach the first controller and lose its local runner.
      expect((await detachNativeSessionsForRestart([id])).detachedRunIds).toEqual([id]);
      await stopOwnedProcessGroup(submitted.processPid, scopedRunnerdStateRoot(input));
      await heartbeat.drainActiveRunExecutions();
      await db.update(nativeRunFinalizations).set({ controllerBootId: randomUUID(), controllerPid: 2_000_000_001 })
        .where(eq(nativeRunFinalizations.runId, id));
      const before = await events();
      expect(before.map(event => event.eventType)).toContain("turn.started");
      expect(before.map(event => event.eventType)).not.toContain("turn.completed");
      expect((await run()).status).toBe("running");
      comments.push({ ...comments[0]!, id: 9002, body: "New note after submission." });
      const contract = envelope.completionContract;
      await writeFile(provider.result, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
        summary: "Reviewed the original change.", completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true,
          criteria: contract.criteria.map(({ id }: { id: string }) => ({ criterionId: id, status: "satisfied", evidenceRefs: [] })),
          remainingWork: [] }, evidence: [], verification: [], artifacts: [], attentionRequests: [] }));

      heartbeat = heartbeatService(db, { runtimeEnv: {} });
      const recovery = await heartbeat.recoverNativeRunsAfterRestart(new Date(), [id]);
      expect(recovery.claims).toEqual([expect.objectContaining({ kind: "resume_dead_runner", runId: id })]);
      await heartbeat.drainActiveRunExecutions();
      const recovered = await run();
      if (recovered.finishedAt) activeRunId = undefined;
      const requests = await provider.requests();
      const log = (await readFile(provider.calls, "utf8")).trim().split("\n");
      console.info("Review provider calls:", log.join(", "));
      expect(recovered).toMatchObject({ status: "succeeded", error: null, errorCode: null, finishedAt: expect.any(Date),
        resultJson: { nativeResult: { reportedWorkDisposition: "done" } } });
      expect(log.filter(line => line === "process-start")).toHaveLength(2);
      expect(log).toContain("wake-comments:complete");
      expect(log).toContain("terminal-result:accepted");
      expect(requests.filter(request => request.method === "thread/start")).toHaveLength(1);
      const resumes = requests.slice(first.length).filter(request => request.method === "thread/resume");
      expect(resumes.map(request => request.params?.threadId)).toEqual([turn.threadId]);
      expect(requests.filter(request => request.method === "turn/start" || request.method === "turn/steer")).toEqual([...starts, ...steers]);
      const wakeAfter = recovered.contextSnapshot!.paperclipWake as Record<string, unknown>;
      expect(wakeAfter.commentIds).toEqual(wakeCommentIds);
      expect(wakeAfter.githubReviewOpening).toBe(opening);
      expect(recovered.runnerProfileJson!.nativeExecutionInput).toEqual(submitted.runnerProfileJson!.nativeExecutionInput);
      expect(await reads()).toEqual(calls);
      expect(github).toEqual(readsBeforeRestart);
      const after = await events();
      expect(after.slice(0, before.length)).toEqual(before);
      expect(after.slice(before.length).map(event => event.eventType)).toEqual(expect.arrayContaining([
        "native.recovery.transition", "session.resumed", "turn.completed", "run.result.accepted", "run.terminal",
      ]));
      expect(JSON.stringify([recovered, requests, after, calls])).not.toContain(registered);
    } finally {
      try {
        if (activeRunId) await heartbeat?.cancelRun(activeRunId);
        await heartbeat?.drainActiveRunExecutions();
      } finally {
        provider.close();
        runnerPrpWebSocketInternals.resetForTests();
        server.closeAllConnections();
        await new Promise<void>(resolve => server.close(() => resolve()));
        vi.unstubAllGlobals();
        vi.unstubAllEnvs();
        cleanup();
      }
    }
  }, 120_000);
});
