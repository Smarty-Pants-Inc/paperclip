import { createHash, randomUUID } from "node:crypto";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { startRunnerApiTestServer } from "../../__tests__/helpers/runner-api-server.js";
import { createLocalAgentJwt } from "../../agent-auth-jwt.js";
import { priorRecoveryApiReceipt } from "../recovery-effect-receipts.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

const COMMENT = "POST /api/issues/{id}/comments";
const RUNNER_CALL_HEADER = "X-Paperclip-Runner-Call";
const callKey = (callId: string) => createHash("sha256").update(callId).digest("hex");

type Fixture = Awaited<ReturnType<Awaited<ReturnType<typeof startRunnerApiTestServer>>["fixture"]>>;
type Result = Record<string, any>;

// A runner-keyed call that arrives after its run already finished. Real database,
// real app, routes and middleware over real HTTP; the test stands in for a
// straggling or retried runner request carrying a valid run-scoped agent JWT.

describe("a runner call sent after its run has finished", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const saved = {
    jwt: process.env.PAPERCLIP_AGENT_JWT_SECRET,
    masterKey: process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE,
    tools: process.env.PAPERCLIP_RUNNER_API_TOOLS_ENABLED,
    toolCompanies: process.env.PAPERCLIP_RUNNER_API_TOOLS_COMPANY_IDS,
  };
  const restore = (name: string, value: string | undefined) => {
    if (value === undefined) delete process.env[name];
    else process.env[name] = value;
  };
  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    delete process.env.PAPERCLIP_RUNNER_API_TOOLS_ENABLED;
    delete process.env.PAPERCLIP_RUNNER_API_TOOLS_COMPANY_IDS;
    server = await startRunnerApiTestServer();
    process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = join(server.root, "master.key");
  }, 60_000);
  afterAll(async () => {
    try { await server?.close(); }
    finally {
      restore("PAPERCLIP_AGENT_JWT_SECRET", saved.jwt);
      restore("PAPERCLIP_SECRETS_MASTER_KEY_FILE", saved.masterKey);
      restore("PAPERCLIP_RUNNER_API_TOOLS_ENABLED", saved.tools);
      restore("PAPERCLIP_RUNNER_API_TOOLS_COMPANY_IDS", saved.toolCompanies);
    }
  });

  const call = (authority: PaperclipRunnerToolAuthority, callId: string, operationId: string, pathParams: Record<string, string>, body?: unknown) =>
    authority.execute({ tool: "call_api", callId, arguments: { operationId, pathParams, ...(body === undefined ? {} : { body }) } }) as Promise<Result>;
  const comment = (authority: PaperclipRunnerToolAuthority, callId: string, id: string, body: string) => call(authority, callId, COMMENT, { id }, { body });
  const runAuthority = (fixture: Fixture, runId: string) =>
    new PaperclipRunnerToolAuthority(server.db, { ...fixture.authority.binding, runId });
  const finish = (runId: string) => server.db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
  async function laterRun(fixture: Fixture, retryOf: string | null) {
    const id = randomUUID();
    await server.db.insert(heartbeatRuns).values({ id, companyId: fixture.companyId, agentId: fixture.agentId, status: "running",
      runtimeMode: "native", nativeIssueId: fixture.issueId, retryOfRunId: retryOf, invocationSource: retryOf ? "automation" : "assignment",
      contextSnapshot: { issueId: fixture.issueId } });
    await server.db.update(issues).set({ executionRunId: id }).where(eq(issues.id, fixture.issueId));
    return { id, authority: runAuthority(fixture, id) };
  }
  const activity = (runId: string, action: string, callId: string) => server.db.select({ details: activityLog.details }).from(activityLog)
    .where(and(eq(activityLog.runId, runId), eq(activityLog.action, action), sql`${activityLog.details}->>'callKey' = ${callKey(callId)}`));
  const commentsOn = (issueId: string) => server.db.select({ body: issueComments.body }).from(issueComments).where(eq(issueComments.issueId, issueId));
  /** A new runner-keyed request with a valid run-scoped JWT for the finished run. */
  async function sendLateComment(fixture: Fixture, callId: string, body: string) {
    const token = createLocalAgentJwt(fixture.agentId, fixture.companyId, "paperclip_runner", fixture.runId)!;
    const response = await fetch(`${server.apiUrl}/api/issues/${fixture.issueId}/comments`, {
      method: "POST",
      headers: { "content-type": "application/json", authorization: `Bearer ${token}`, "X-Paperclip-Run-Id": fixture.runId,
        [RUNNER_CALL_HEADER]: callKey(callId) },
      body: JSON.stringify({ body }),
    });
    return { response, data: await response.json() as Record<string, any> };
  }

  it("refuses a late runner-keyed call and records no arrival marker on refusal", async () => {
    const fixture = await server.fixture();
    await finish(fixture.runId);
    const callId = "late-after-finish";
    const { response, data } = await sendLateComment(fixture, callId, "Late note.");
    expect({ status: response.status, data }).toEqual({ status: 409, data: { error: "This run has finished, so the call was not run.", code: "runner_call_run_finished" } });
    // The route never ran: no comment and no effect.
    expect(await commentsOn(fixture.issueId)).toEqual([]);
    await vi.waitFor(async () => expect(await activity(fixture.runId, "runner.api_completed", callId))
      .toEqual([{ details: { callKey: callKey(callId), status: 409 } }]), { timeout: 10_000, interval: 25 });
    // The refusal proved the route did not run, so no arrival marker may be written for this call.
    expect(await activity(fixture.runId, "runner.api_received", callId)).toEqual([]);
  }, 60_000);

  it("settles that refused call's unknown receipt as rejected, not fenced, so the next run may call", async () => {
    const fixture = await server.fixture();
    await finish(fixture.runId);
    const callId = "late-receipt";
    const { response, data } = await sendLateComment(fixture, callId, "Late note.");
    expect({ status: response.status, data }).toEqual({ status: 409, data: { error: "This run has finished, so the call was not run.", code: "runner_call_run_finished" } });
    await vi.waitFor(async () => expect(await activity(fixture.runId, "runner.api_completed", callId))
      .toEqual([{ details: { callKey: callKey(callId), status: 409 } }]), { timeout: 10_000, interval: 25 });
    // The runner kept this call's pending receipt with arrival: "marked" because it never learned the server's refusal.
    const key = callKey(callId);
    const [run] = await server.db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, fixture.runId));
    await server.db.update(heartbeatRuns).set({ resultJson: { ...(run?.resultJson ?? {}), apiToolReceipts: {
      [key]: { operationId: COMMENT, digest: "late-receipt-digest", state: "pending", arrival: "marked" },
    } } }).where(eq(heartbeatRuns.id, fixture.runId));

    const retry = await laterRun(fixture, fixture.runId);
    expect(await priorRecoveryApiReceipt(server.db, { companyId: fixture.companyId, issueId: fixture.issueId,
      runId: retry.id, operationId: COMMENT, digest: "late-receipt-digest" })).toBeNull();
    // The task is not left waiting for a person: the next run makes the call itself.
    expect(await comment(retry.authority, "late-receipt-retry", fixture.issueId, "Late note.")).toMatchObject({ ok: true, status: 201 });
    expect(await commentsOn(fixture.issueId)).toEqual([{ body: "Late note." }]);
  }, 60_000);

  it("does not let the runner's tool authority originate a new call for a finished run", async () => {
    const fixture = await server.fixture();
    await finish(fixture.runId);
    await expect(comment(fixture.authority, "after-finish", fixture.issueId, "After finish."))
      .rejects.toThrow("paperclip_runner_tool_binding_not_authorized");
    expect(await activity(fixture.runId, "runner.api_received", "after-finish")).toEqual([]);
    expect(await commentsOn(fixture.issueId)).toEqual([]);
  }, 60_000);
});
