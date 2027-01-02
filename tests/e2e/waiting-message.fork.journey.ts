import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { expect, test, type APIResponse, type Page } from "@playwright/test";

async function json<T = Record<string, any>>(response: APIResponse): Promise<T> {
  expect(response.ok(), `${response.status()} ${response.url()}: ${await response.text()}`).toBe(true);
  return response.json();
}

const WAITING = "Waiting until your agent can pick this up. Your message is saved.";
const PAUSED = /paused after a problem/i;
const SIZES = { desktop: { width: 1280, height: 900 }, phone: { width: 390, height: 844 } };

// Not a model adapter. A run ends at once unless the hold file is there; then it works until the release file says how it
// ends: "die" kills its own process, anything else lets it finish. A "fail" file makes a run end with an error.
const AGENT = `const fs=require('fs'),p=require('path'),dir=process.argv[1],at=n=>p.join(dir,n);
if(fs.existsSync(at('fail')))process.exit(1);
if(fs.existsSync(at('hold'))){const w=fs.watch(dir,done);function done(){if(!fs.existsSync(at('release')))return;w.close();
if(fs.readFileSync(at('release'),'utf8')==='die')process.kill(process.pid,'SIGKILL')}done()}`;

// A person writes on a task, or in a chat, that another run of the same agent holds. The message only waits.
async function heldByOtherWork(page: Page, kind: "task" | "chat", dir: string, firstRun: "succeeds" | "fails" = "succeeds") {
  const api = page.request;
  // Written aside and moved into place, so a waiting run never reads a file that is only half there.
  const control = (name: string, text = "") => {
    fs.writeFileSync(`${dir}/${name}.new`, text);
    fs.renameSync(`${dir}/${name}.new`, `${dir}/${name}`);
  };
  fs.mkdirSync(dir, { recursive: true });
  const company = await json(await api.post("/api/companies", { data: { name: `Waiting ${randomUUID()}` } }));
  const agent = await json(await api.post(`/api/companies/${company.id}/agents`, { data: {
    name: "Busy worker", role: "engineer", adapterType: "process",
    adapterConfig: { command: process.execPath, args: ["-e", AGENT, dir] },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
  } }));
  const say = async (issueId: string, body: string) =>
    json(await api.post(`/api/issues/${issueId}/comments`, { data: { body, clientRequestId: randomUUID() } }));
  // A task that stands open with a later check planned: a finished run does not ask for another one.
  const later = { monitor: { nextCheckAt: new Date(Date.now() + 86_400_000).toISOString(), notes: "Look again tomorrow", scheduledBy: "board" } };
  const newTask = async (title: string, executionPolicy?: typeof later) => json(await api.post(`/api/companies/${company.id}/issues`, { data: {
    title, description: "Please do the work.", status: executionPolicy ? "in_progress" : "todo", assigneeAgentId: agent.id, executionPolicy } }));
  const runs = async () => (await json<Array<Record<string, any>>>(await api.get(`/api/companies/${company.id}/heartbeat-runs?limit=100`)))
    .filter(run => run.agentId === agent.id);

  if (firstRun === "fails") control("fail");
  const held = kind === "chat"
    ? await json(await api.post(`/api/companies/${company.id}/chats/${agent.id}`, { data: {} }))
    : await newTask("The task she writes on", later);
  if (kind === "chat") await say(held.id, "Please start the work.");
  const read = async () => json(await api.get(`/api/issues/${held.id}`));
  await expect.poll(async () => (await runs()).map(run => run.status), { timeout: 60_000 })
    .toContain(firstRun === "fails" ? "failed" : "succeeded");
  await expect.poll(async () => (await runs()).filter(run => ["queued", "running"].includes(run.status)).length, { timeout: 60_000 }).toBe(0);
  fs.rmSync(`${dir}/fail`, { force: true });
  // A moment after a failed run the server sets its task to Blocked. The other run takes the task after that: a message on a
  // task that reads Blocked when she writes it reopens the task and starts a run of its own, so nothing would wait.
  if (firstRun === "fails") await expect.poll(async () => (await read()).status, { timeout: 60_000 }).toBe("blocked");
  if (kind === "task" && firstRun === "succeeds") await json(await api.fetch(`/api/issues/${held.id}`, { method: "PATCH", data: { status: "in_progress", executionPolicy: later } }));

  // A finished run lets go of its task a moment after it reads as finished.
  await expect.poll(async () => { const task = await read(); return task.executionRunId ?? task.checkoutRunId ?? null; }, { timeout: 60_000 }).toBeNull();

  control("hold");
  const other = await newTask("The agent is busy here");
  let busyRunId = "";
  await expect.poll(async () => {
    busyRunId = (await runs()).find(run => run.status === "running" && run.contextSnapshot?.issueId === other.id)?.id ?? "";
    return busyRunId;
  }, { timeout: 60_000 }).toBeTruthy();

  // The busy run takes this task along, as an agent's own calls do: it writes a document into it, or checks it out. A chat
  // is checked out, and so is a task whose run failed, which the server may have set to blocked by now.
  const key = (await json(await api.post(`/api/agents/${agent.id}/keys`, { data: { name: "journey" } }))).token;
  const headers = { authorization: `Bearer ${key}`, "x-paperclip-run-id": busyRunId };
  await json(kind === "chat" || firstRun === "fails"
    ? await api.post(`/api/issues/${held.id}/checkout`, { headers, data: { agentId: agent.id, expectedStatuses: ["todo", "in_review", "in_progress", "blocked"] } })
    : await api.put(`/api/issues/${held.id}/documents/notes`, { headers, data: { title: "Notes", format: "markdown", body: "Notes", baseRevisionId: null } }));
  expect((await read()).executionRunId, "the other run holds the task").toBe(busyRunId);

  const path = `/${company.issuePrefix}/${kind === "chat" ? `chats/${agent.id}` : `issues/${held.identifier}`}`;
  // The runs that were given her message.
  const runsWith = async (commentId: string) => (await runs()).filter(run =>
    run.contextSnapshot?.wakeCommentId === commentId || run.contextSnapshot?.wakeCommentIds?.includes(commentId));
  // Her message is saved and queued behind the other run, which still holds the task, and no run has it yet.
  const waitsBehind = async (commentId: string) => {
    await expect.poll(async () => {
      const queue = await json(await api.get(`/api/issues/${held.id}/queued-comments`));
      return { state: queue.state, hers: queue.entries.some((entry: any) => entry.comment.id === commentId),
        holder: (await read()).executionRunId, runs: (await runsWith(commentId)).length };
    }, { message: "her message waits behind the other run", timeout: 30_000 })
      .toEqual({ state: "deferred", hers: true, holder: busyRunId, runs: 0 });
  };
  // Lets every run that still waits for the file end, also after a failed expectation.
  const letGo = () => { if (!fs.existsSync(`${dir}/release`)) control("release"); };
  return { held, busyRunId, runs, runsWith, waitsBehind, letGo, read, control, path };
}

async function open(page: Page, path: string) {
  await page.route("**/api/announcements/current", route => route.fulfill({ json: null }));
  await page.goto(path);
  await expect(page.locator('[contenteditable="true"]').last()).toBeVisible({ timeout: 30_000 });
}

// Returns once the server has saved the message, with its id. The page posts under the task's id or its short name.
async function write(page: Page, text: string): Promise<string> {
  const composer = page.locator('[contenteditable="true"]').last();
  await composer.click();
  await composer.pressSequentially(text);
  const posted = page.waitForResponse(response => response.request().method() === "POST"
    && /^\/api\/issues\/[^/]+\/comments$/.test(new URL(response.url()).pathname), { timeout: 30_000 });
  await page.keyboard.press("Enter");
  return (await json(await posted)).id;
}

async function readsAsWaiting(page: Page, when: string) {
  await expect(page.getByText(WAITING).first(), `${when}: the page says why`).toBeVisible({ timeout: 30_000 });
  await expect(page.getByText(PAUSED), `${when}: no failure`).toHaveCount(0);
  await expect(page.getByRole("button", { name: "Retry", exact: true }), `${when}: no Retry`).toHaveCount(0);
}

for (const kind of ["task", "chat"] as const) {
  for (const [size, viewport] of Object.entries(SIZES)) {
    test(`a message on a ${kind} held by the agent's other work waits, without red and without Retry (${size})`, async ({ page, context }, testInfo) => {
      test.setTimeout(240_000);
      await page.setViewportSize(viewport);
      const { busyRunId, runs, runsWith, waitsBehind, letGo, read, control, path } = await heldByOtherWork(page, kind, testInfo.outputPath("agent"));
      try {
        // She writes on one page; a second one was open before and is left alone.
        const left = await context.newPage();
        await left.setViewportSize(viewport);
        await open(left, path);
        await open(page, path);
        const message = await write(page, "Please also check the totals.");
        const sent = Date.now();
        await waitsBehind(message);
        await readsAsWaiting(page, "her page");
        await readsAsWaiting(left, "the page left open");
        // Past the ten seconds after which the message used to read as failed, and well past them.
        while (Date.now() - sent < 70_000) {
          expect((await read()).interruption, "the server's answer while the other run works").toMatchObject({ state: "working", canRetry: false });
          await page.waitForTimeout(1_000);
        }
        await readsAsWaiting(left, "after 70 seconds, left open");
        const anew = await context.newPage();
        await anew.setViewportSize(viewport);
        await open(anew, path);
        await readsAsWaiting(anew, "after 70 seconds, opened anew");
        await anew.screenshot({ path: testInfo.outputPath(`${kind}-${size}-waiting.png`) });

        // The hand-over: every answer from before the other run ends until the message's own run is over.
        const answers: Array<{ state: string; canRetry: boolean }> = [];
        let over = false;
        const asking = (async () => {
          while (!over) {
            const shown = (await read()).interruption;
            if (shown) answers.push({ state: shown.state, canRetry: shown.canRetry });
            await page.waitForTimeout(100);
          }
        })();
        control("release");
        await expect.poll(async () => (await runsWith(message)).map(run => run.status), { message: "one run takes her message", timeout: 150_000 })
          .toEqual(["succeeded"]);
        over = true;
        await asking;
        expect((await runs()).find(run => run.id === busyRunId)?.status).toBe("succeeded");
        expect(answers.filter(answer => answer.state === "failed" || answer.canRetry), `${answers.length} answers at the hand-over`).toEqual([]);
        await expect(page.getByText(WAITING)).toHaveCount(0, { timeout: 30_000 });
      } finally {
        letGo();
      }
    });
  }

  test(`a message on a ${kind} still starts by itself when the other run's process dies`, async ({ page }, testInfo) => {
    test.setTimeout(240_000);
    const dir = testInfo.outputPath("agent");
    const { busyRunId, runs, runsWith, waitsBehind, letGo, read, control, path } = await heldByOtherWork(page, kind, dir);
    try {
      await open(page, path);
      const message = await write(page, "Please also check the totals.");
      await waitsBehind(message);
      await readsAsWaiting(page, "while the other run works");
      fs.rmSync(`${dir}/hold`);
      control("release", "die");
      await expect.poll(async () => (await runs()).find(run => run.id === busyRunId)?.status, { message: "the other run fails", timeout: 60_000 })
        .toBe("failed");
      await expect.poll(async () => (await runsWith(message)).map(run => run.status), { message: "one run takes her message", timeout: 150_000 })
        .toEqual(["succeeded"]);
      expect((await read()).interruption?.canRetry ?? false).toBe(false);
    } finally {
      letGo();
    }
  });
}

test("a message still reads as failed, with Retry, when the task's own last run failed", async ({ page, context }, testInfo) => {
  test.setTimeout(240_000);
  const { waitsBehind, letGo, read, path } = await heldByOtherWork(page, "task", testInfo.outputPath("agent"), "fails");
  try {
    await open(page, path);
    const message = await write(page, "Please try again.");
    const sent = Date.now();
    await waitsBehind(message);
    // The task read as failed before she wrote. It still does while her message waits, also once it is older than the ten
    // seconds that any message counts as on its way.
    while (Date.now() - sent < 12_000) {
      await page.waitForTimeout(1_000);
      if (Date.now() - sent > 11_000) expect((await read()).interruption).toMatchObject({ state: "failed", canRetry: true });
    }
    await waitsBehind(message);
    const anew = await context.newPage();
    await open(anew, path);
    await expect(anew.getByRole("button", { name: "Retry", exact: true })).toBeVisible({ timeout: 30_000 });
    await expect(anew.getByText(WAITING)).toHaveCount(0);
  } finally {
    letGo();
  }
});
