import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { expect, test, type APIRequestContext, type APIResponse, type TestInfo } from "@playwright/test";

async function json<T = Record<string, any>>(response: APIResponse): Promise<T> {
  // The status only: a body can hold an agent's key, and the assertion message goes into the uploaded report.
  expect(response.ok(), `${new URL(response.url()).pathname}: ${response.status()}`).toBe(true);
  return response.json();
}

// Not a model adapter. Each run writes its process id, then works until the release file exists.
const WORK = "const fs=require('fs'),p=require('path'),[pid,release]=process.argv.slice(1);fs.writeFileSync(pid,String(process.pid));" +
  "const w=fs.watch(p.dirname(release),done);function done(){if(fs.existsSync(release))w.close()}done()";

async function company(api: APIRequestContext, testInfo: TestInfo) {
  fs.mkdirSync(testInfo.outputDir, { recursive: true });
  const { id } = await json(await api.post("/api/companies", { data: { name: `Force cancel ${randomUUID()}` } }));
  const agent = async (name: string, role: string) => {
    const pidFile = testInfo.outputPath(`${name}.pid`);
    const release = testInfo.outputPath(`${name}.release`);
    const row = await json(await api.post(`/api/companies/${id}/agents`, { data: { name, role, adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", WORK, pidFile, release] },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } } } }));
    // A new agent is paused while it is prepared, and another agent cannot give it work before it is ready.
    await expect.poll(async () => (await json(await api.get(`/api/agents/${row.id}`))).status, { message: `${name} is ready` }).not.toBe("paused");
    const { token } = await json(await api.post(`/api/agents/${row.id}/keys`, { data: { name: "task tool" } }));
    return { id: row.id as string, headers: { authorization: `Bearer ${token}` }, release: () => fs.writeFileSync(release, ""),
      pid: () => Number(fs.readFileSync(pidFile, "utf8")) };
  };
  const newTask = async (data: Record<string, unknown>, headers?: Record<string, string>) =>
    json(await api.post(`/api/companies/${id}/issues`, { data: { description: "Do the work.", status: "todo", ...data }, headers }));
  const task = async (taskId: string) => json(await api.get(`/api/issues/${taskId}`));
  const runsOf = async (taskId: string) => {
    const rows = await json<Array<Record<string, any>>>(await api.get(`/api/companies/${id}/heartbeat-runs?limit=100`));
    return rows.filter(run => run.contextSnapshot?.issueId === taskId);
  };
  const liveRun = async (taskId: string) => {
    await expect.poll(async () => (await runsOf(taskId)).map(run => run.status), { message: "the task's run is live" }).toEqual(["running"]);
    return (await runsOf(taskId))[0]!.id as string;
  };
  return { agent, newTask, task, runsOf, liveRun };
}

const alive = (pid: number) => { try { process.kill(pid, 0); return true; } catch { return false; } };
const UNBOUND = { status: "cancelled", executionRunId: null, checkoutRunId: null, executionLockedAt: null };

// A lead gives a worker a task, sees that it is a duplicate, and cancels it with its task tool while the worker works on it.
test("a lead's forced cancel stops the live run of the cancelled task", async ({ request: api }, testInfo) => {
  test.setTimeout(120_000);
  const c = await company(api, testInfo);
  const lead = await c.agent("Lead", "ceo");
  const worker = await c.agent("Worker", "engineer");
  const child = await c.newTask({ title: "Duplicate task", assigneeAgentId: worker.id }, lead.headers);
  const runId = await c.liveRun(child.id);
  await expect.poll(async () => (await c.task(child.id)).executionRunId, { message: "the task names its run" }).toBe(runId);
  await expect.poll(() => { try { return alive(worker.pid()); } catch { return false; } }, { message: "the worker works" }).toBe(true);

  const refused = await api.post(`/api/issues/${child.id}/cancel`, { headers: lead.headers, data: { reason: "Duplicate" } });
  expect(refused.status(), "a cancel without force is refused while the run is live").toBe(409);
  await json(await api.post(`/api/issues/${child.id}/cancel`, { headers: lead.headers, data: { force: true, reason: "Duplicate" } }));

  try {
    await expect.poll(async () => (await c.runsOf(child.id)).map(({ id, status, errorCode }) => ({ id, status, errorCode })),
      { timeout: 20_000, message: "the live run is cancelled with its task" }).toEqual([{ id: runId, status: "cancelled", errorCode: "issue_cancelled" }]);
    await expect.poll(() => alive(worker.pid()), { message: "the worker's process has stopped" }).toBe(false);
    expect(await c.task(child.id)).toMatchObject(UNBOUND);
  } finally {
    worker.release();
  }
});

// A lead's run can check out a second task beside its own. That task then names the lead's run, which works on another task.
test("a forced cancel leaves a run that works on another task running", async ({ request: api }, testInfo) => {
  test.setTimeout(120_000);
  const c = await company(api, testInfo);
  const lead = await c.agent("Lead", "ceo");
  const own = await c.newTask({ title: "The lead's own task", assigneeAgentId: lead.id });
  const runId = await c.liveRun(own.id);
  const headers = { ...lead.headers, "x-paperclip-run-id": runId };
  const second = await c.newTask({ title: "Second task", parentId: own.id });
  await json(await api.post(`/api/issues/${second.id}/checkout`, { headers, data: { agentId: lead.id, expectedStatuses: ["todo"] } }));
  expect(await c.task(second.id), "the second task names the lead's run").toMatchObject({ status: "in_progress", checkoutRunId: runId });

  await json(await api.post(`/api/issues/${second.id}/cancel`, { headers, data: { force: true, reason: "Duplicate" } }));
  expect(await c.task(second.id)).toMatchObject(UNBOUND);
  expect((await c.runsOf(own.id)).map(run => run.status), "the lead still works on its own task").toEqual(["running"]);
  lead.release();
  await expect.poll(async () => (await c.runsOf(own.id)).find(run => run.id === runId)?.status, { timeout: 30_000 }).toBe("succeeded");
});
