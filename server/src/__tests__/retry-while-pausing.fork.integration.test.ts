import { randomUUID } from "node:crypto";
import { existsSync, mkdtempSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agentWakeupRequests, authUsers, heartbeatRuns, instanceUserRoles } from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { heartbeatService } from "../services/heartbeat.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

// The second assignment holds Pause open from SIGTERM until the test releases it.
// Both sides of the press see "pausing" without relying on a timing window.
const builder = `
  const fs = require("node:fs");
  const file = name => process.env.TEST_DIR + "/" + name;
  if (!fs.existsSync(file("busy"))) process.exit(1);
  if (fs.existsSync(file("release"))) process.exit(0);
  process.on("SIGTERM", () => fs.writeFileSync(file("stopping"), ""));
  fs.watch(process.env.TEST_DIR, () => { if (fs.existsSync(file("release"))) process.exit(0); });
  fs.writeFileSync(file("working"), "");
`;

describe("an accepted Retry across an agent pause", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const person = randomUUID();
  let cookie: string;
  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    server = await startRunnerApiTestServer({ humanSessions: true });
    await server.db.insert(authUsers).values({ id: person, name: "Pat", email: `${person}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await server.db.insert(instanceUserRoles).values({ userId: person, role: "instance_admin" });
    cookie = await server.humanSession(person);
  }, 120_000);
  afterAll(async () => {
    await server?.close();
    vi.unstubAllEnvs();
  });

  async function api(path: string, body?: object, method = body ? "POST" : "GET", token?: string) {
    const response = await fetch(`${server.apiUrl}/api${path}`, {
      method, headers: { "Content-Type": "application/json", Origin: server.apiUrl,
        ...(token ? { Authorization: `Bearer ${token}` } : { Cookie: cookie }) }, body: JSON.stringify(body),
    });
    const result = await response.json();
    expect(response.ok, `${method} ${path}: ${response.status} ${result?.error ?? ""}`).toBe(true);
    return result;
  }

  for (const who of ["person", "main agent"]) {
    const cases = ["pausing", "waiting for another task"];
    if (who === "person") cases.push("archive", "terminate", "cancel");
    it.each(cases)(`${who}: %s`, async when => {
      const { db } = server;
      const dir = mkdtempSync(join(server.root, "builder-"));
      const mark = (name: string) => writeFileSync(join(dir, name), "");
      const waitFor = (name: string) => expect.poll(() => existsSync(join(dir, name)), { timeout: 30_000 }).toBe(true);
      const company = await api("/companies", { name: "Test Retry" });
      const create = (name: string, script: string) => api(`/companies/${company.id}/agents`, {
        name, adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", script],
          graceSec: 60, env: { TEST_DIR: dir } }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
      });
      const agent = await create("Builder", builder);
      const task = (title: string, assigneeAgentId?: string) =>
        api(`/companies/${company.id}/issues`, { title, assigneeAgentId, status: "todo" });
      const runs = (id: string) => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, id));
      const state = async () => (await api(`/agents/${agent.id}`)).lifecycleState;
      const reaches = (value: string) => expect.poll(state, { timeout: 30_000 }).toBe(value);
      await reaches("ready");
      const issue = await task("Build the parser", agent.id);
      const interruption = async () => (await api(`/issues/${issue.id}`)).interruption;
      await expect.poll(async () => (await interruption())?.canRetry, { timeout: 30_000 }).toBe(true);
      const observedRunId = (await interruption()).observedRunId;
      let token: string | undefined;
      let pressingRun: string | undefined;
      try {
        if (who === "main agent") {
          const main = await create("Assistant", 'require("node:fs").watch(process.env.TEST_DIR, () => {})');
          const path = `/companies/${company.id}/primary-agent/me`;
          await api(path, { primaryAgentId: main.id }, "PUT");
          await api(path + "/answers", { enabled: true, confirmMeaning: "acts_with_my_authority" }, "PUT");
          const watch = await task("Watch the build", main.id);
          const live = async () => (await runs(watch.id)).find(run => run.status === "running");
          await expect.poll(live, { timeout: 30_000 }).toBeDefined();
          pressingRun = (await live())!.id;
          token = createLocalAgentJwt(main.id, company.id, "process", pressingRun, person);
        }
        const pause = () => api(`/agents/${agent.id}/pause`, {});
        let pausing: Promise<unknown> | undefined;
        let blocker: string | undefined;
        if (when === "pausing") {
          mark("busy");
          await task("Other work", agent.id);
          await waitFor("working");
          pausing = pause();
          await waitFor("stopping");
          expect(await state()).toBe("pausing");
        } else {
          blocker = (await task("Needed first")).id;
          await api(`/issues/${issue.id}`, { blockedByIssueIds: [blocker] }, "PATCH");
        }
        const press = await api(`/issues/${issue.id}/retry`, { observedRunId, idempotencyKey: randomUUID() }, "POST", token);
        expect(press.accepted).toBe(true);
        const receipt = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, press.requestId)))[0];
        expect(await receipt()).toMatchObject({ status: "deferred_issue_execution", runId: null });
        if (pausing) expect(await state()).toBe("pausing");
        mark("busy");
        mark("release");
        if (when === "archive") {
          // Archive itself requests a permanent pause.
          await api(`/companies/${company.id}/archive`, {});
        } else {
          await (pausing ?? pause());
          await reaches("paused");
          expect(await receipt()).toMatchObject({ status: "deferred_issue_execution", runId: null });
          // Ending the agent or cancelling the task must still withdraw a kept Retry.
          if (when === "terminate") await api(`/agents/${agent.id}/terminate`, {});
          if (when === "cancel") await api(`/issues/${issue.id}/tree-holds`, { mode: "cancel", reason: "Stop this work" });
        }
        if (when === "archive" || when === "terminate" || when === "cancel") {
          await expect.poll(receipt, { timeout: 30_000 }).toMatchObject({ status: "cancelled", runId: null });
          return;
        }
        await api(`/agents/${agent.id}/resume`, {});
        await reaches("ready");
        // This test server has no scheduler. Exercise the real receipt sweep,
        // including a second pass after the run finishes.
        const sweep = () => heartbeatService(db).resumeDeferredExecutionReceipts({ companyId: company.id, requestId: press.requestId });
        if (blocker) {
          await sweep();
          expect(await receipt()).toMatchObject({ status: "deferred_issue_execution", runId: null });
          await api(`/issues/${blocker}`, { status: "done" }, "PATCH");
        }
        await sweep();
        const retries = async () => (await runs(issue.id)).filter(run => run.contextSnapshot?.taskRetryRequestId === press.requestId);
        await expect.poll(async () => (await retries()).map(run => run.status), { timeout: 30_000 }).toEqual(["succeeded"]);
        await sweep();
        expect(await retries()).toMatchObject([{ id: (await receipt())?.runId, startedAt: expect.any(Date) }]);
        expect((await runs(issue.id)).some(run => run.contextSnapshot?.wakeReason === "issue_blockers_resolved")).toBe(false);
      } finally {
        mark("release");
        if (pressingRun) await api(`/heartbeat-runs/${pressingRun}/cancel`, {});
      }
    }, 90_000);
  }
});
