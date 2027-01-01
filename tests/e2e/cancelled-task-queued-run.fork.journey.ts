import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { expect, test, type APIResponse } from "@playwright/test";

async function json<T = Record<string, any>>(response: APIResponse): Promise<T> {
  expect(response.ok(), `${response.status()}: ${await response.text()}`).toBe(true);
  return response.json();
}

// A person cancels a task while its run still waits for the agent to be free.
// The waiting run must never start, also when a person's message queued it.
test("a run that waits for a busy agent never starts after a person cancels its task", async ({ request: api }, testInfo) => {
  test.setTimeout(120_000);
  const release = testInfo.outputPath("release");
  fs.mkdirSync(testInfo.outputDir, { recursive: true });
  const company = await json(await api.post("/api/companies", { data: { name: `Cancel queued ${randomUUID()}` } }));
  // Not a model adapter. Each run waits for the release file, so the first task keeps the agent's only slot.
  const agent = await json(await api.post(`/api/companies/${company.id}/agents`, { data: {
    name: "One at a time", role: "engineer", adapterType: "process",
    adapterConfig: { command: process.execPath, args: ["-e",
      "const fs=require('fs'),p=require('path'),f=process.argv[1];const w=fs.watch(p.dirname(f),done);function done(){if(fs.existsSync(f))w.close()}done()", release] },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } },
  } }));
  const newTask = async (title: string) => json(await api.post(`/api/companies/${company.id}/issues`, { data: {
    title, description: "Do the work.", status: "todo", assigneeAgentId: agent.id } }));
  const comment = async (taskId: string, data: Record<string, unknown>) =>
    json(await api.post(`/api/issues/${taskId}/comments`, { data: { clientRequestId: randomUUID(), ...data } }));
  const runsOf = async (taskId: string) => {
    const rows = await json<Array<Record<string, any>>>(await api.get(`/api/companies/${company.id}/heartbeat-runs?limit=100`));
    return rows.filter(run => run.contextSnapshot?.issueId === taskId);
  };

  const busy = await newTask("Keeps the agent busy");
  await expect.poll(async () => (await runsOf(busy.id)).map(run => run.status), { message: "the first task holds the agent" })
    .toEqual(["running"]);

  const task = await newTask("Cancelled while it waits");
  const message = await comment(task.id, { body: "Please also check the second page." });
  let waitingId: string | undefined;
  await expect.poll(async () => {
    waitingId = (await runsOf(task.id)).find(run => run.status === "queued"
      && JSON.stringify(run.contextSnapshot).includes(message.id))?.id;
    return waitingId;
  }, { message: "the person's message waits in a queued run" }).toBeTruthy();

  await json(await api.patch(`/api/issues/${task.id}`, { data: { status: "cancelled" } }));
  expect((await runsOf(task.id)).find(run => run.id === waitingId), "the run had not started at the cancel")
    .toMatchObject({ startedAt: null });
  fs.writeFileSync(release, "");

  await expect.poll(async () => (await runsOf(busy.id)).map(run => run.status), { timeout: 30_000 }).not.toContain("running");
  await expect.poll(async () => (await runsOf(task.id)).find(run => run.id === waitingId)?.status,
    { timeout: 45_000, message: "the waiting run is settled" }).toMatch(/^(cancelled|failed|succeeded)$/);
  const settled = (await runsOf(task.id)).map(({ id, status, errorCode, error, startedAt }) => ({ id, status, errorCode, error, startedAt }));
  console.log(`cancelled task: ${JSON.stringify(settled)}`);
  expect(settled.filter(run => run.startedAt), "no run of the cancelled task started").toEqual([]);
  expect(settled.find(run => run.id === waitingId), "the waiting run itself was cancelled").toMatchObject({ status: "cancelled", startedAt: null });
  expect((await json(await api.get(`/api/issues/${task.id}`))).status).toBe("cancelled");

  // The person can still change their mind: a message that reopens the task starts a run.
  await comment(task.id, { body: "Please do it after all.", reopen: true });
  await expect.poll(async () => (await runsOf(task.id)).filter(run => run.startedAt && run.status === "succeeded").length,
    { timeout: 45_000, message: "the reopened task runs" }).toBeGreaterThan(0);
});
