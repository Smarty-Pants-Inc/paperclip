import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type APIRequestContext, type Locator, type Page } from "@playwright/test";
import { json, send } from "./agent-chat.shared";

// pnpm exec playwright test --config tests/e2e/playwright-looked-something-up.config.ts
// (with PAPERCLIP_RUNNER_BINARY set to a built runnerd)
//
// An agent that asks for something long saves the answer as a file and fetches that file. A person reads one quiet line,
// "Looked something up", in place of "Saved a file" and "Downloaded a file". A real file keeps its own line.
const root = process.env.PAPERCLIP_LOOK_UP_DIR!;
const SHOTS = process.env.LOOK_UP_SHOTS;
const REMOVED = /REDACTED|apiPayload|\.json|byteSize/;

type Step = Record<string, unknown>;

test("a look-up is one quiet line, in a running reply and in a finished one, on a computer and a phone", async ({ page, request }) => {
  await json(await request.patch("/api/instance/settings/experimental", {
    data: { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true },
  }));
  const company = await json(await request.post("/api/companies", { data: { name: `Look-ups ${Date.now()}` } }));
  const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
    name: "Alpha", role: "engineer", adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
  } }));
  const chat = await json(await request.post(`/api/companies/${company.id}/chats/${agent.id}`, { data: {} }));
  const upload = await json(await request.post(`/api/companies/${company.id}/issues/${chat.id}/attachments`, {
    multipart: { file: { name: "plan.txt", mimeType: "text/plain", buffer: Buffer.from("The plan.\n") } },
  }));
  const realFile = { artifactId: upload.assetId, byteSize: upload.byteSize, sha256: upload.sha256 };
  // Too long to be shown in an answer, so `call_api` of its content gives the file itself to download.
  const large = await json(await request.post(`/api/companies/${company.id}/issues/${chat.id}/attachments`, {
    multipart: { file: { name: "scan.pdf", mimeType: "application/pdf", buffer: Buffer.alloc(64_000, 7) } },
  }));

  const AGENTS = "GET /api/companies/{companyId}/agents";
  const PROJECTS = "GET /api/companies/{companyId}/projects";
  const TASK = "GET /api/issues/{id}";
  const save = (as: string, operationId = AGENTS, id: string = company.id): Step => ({ tool: "save_api_response", as,
    args: { operationId, pathParams: operationId === TASK ? { id } : { companyId: id } } });
  const fetchOf = (name: string): Step => ({ download: name });
  const look = (name: string, operationId = AGENTS, id?: string): Step[] => [save(name, operationId, id), fetchOf(name)];
  const reached = (name: string) => expect.poll(() => fs.existsSync(path.join(root, `${name}.reached`)), { timeout: 90_000 }).toBe(true);
  const release = (name: string) => fs.writeFileSync(path.join(root, name), "");
  const shot = async (name: string) => { if (SHOTS) await page.screenshot({ path: path.join(SHOTS, `${name}.png`) }); };

  // The newest reply.
  const turn = page.getByTestId("task-chat-runner-turn").last();
  const liveLine = turn.getByTestId("task-chat-activity-viewport");
  let replies = 0;
  const ask = async (question: string, steps: Step[], native = false) => {
    fs.writeFileSync(path.join(root, "script.json"), JSON.stringify({ native, steps, answer: `Answer ${++replies}.` }));
    await send(page, question);
  };
  const settled = async () => {
    await expect.poll(async () => (await comments(request, chat.id, agent.id)), { timeout: 90_000 }).toBe(replies);
    await expect.poll(async () => (await json(await request.get(`/api/issues/${chat.id}/live-runs`))).length, { timeout: 60_000 }).toBe(0);
    await page.reload();
    await expect(turn.getByText(`Answer ${replies}.`)).toBeVisible({ timeout: 45_000 });
  };

  await page.goto(`/${company.issuePrefix}/chats/${agent.id}`);

  // 1. A long reply, watched while it runs. The server's own lock on saved answers keeps the first save waiting.
  await ask("What is going on?", [
    { hold: "start" }, ...look("a"), ...look("b", PROJECTS), { hold: "two" },
    // Two saves and then their two downloads; an answer that is never fetched; one file fetched twice.
    save("c"), save("d", PROJECTS), fetchOf("c"), fetchOf("d"), save("e", TASK, chat.id), ...look("f", TASK, chat.id), fetchOf("f"),
  ]);
  await reached("start");
  await withLock((lock) => lock`select pg_advisory_xact_lock(hashtextextended(${`runner-api-capture:${company.id}`}, 0))`, async () => {
    release("start");
    await expect(liveLine).toHaveText("Looking something up", { timeout: 45_000 });
    await shot("1-running");
  });
  await reached("two");
  await expect(liveLine).toHaveText("Looked something up", { timeout: 45_000 });
  await page.reload();
  await expect(liveLine).toHaveText("Looked something up", { timeout: 45_000 });
  await turn.getByTestId("task-chat-activity-phase-toggle").click();
  const history = turn.getByTestId("task-chat-runner-activity-list");
  await expect.poll(() => rows(history)).toEqual(["Looked up 2 things"]);
  await history.getByRole("button", { name: "Looked up 2 things" }).click();
  await expect.poll(() => rows(history.getByRole("list", { name: "Things looked up" })))
    .toEqual([`Looked something up ${AGENTS}`, `Looked something up ${PROJECTS}`]);
  await shot("2-running-opened");
  release("two");
  await settled();
  // The finished reply's own fold, then its rows: six look-ups are one.
  await openReply(turn);
  await expect.poll(() => rows(turn)).toEqual(["Looked up 6 things", "Check passed Fixture outcome"]);
  await shot("3-finished-six");
  await turn.getByRole("button", { name: "Looked up 6 things" }).click();
  const six = turn.getByRole("list", { name: "Things looked up" });
  await expect.poll(() => rows(six)).toEqual([AGENTS, PROJECTS, AGENTS, PROJECTS, TASK, TASK].map(op => `Looked something up ${op}`));
  await six.getByRole("button").first().click();
  await expect(six.getByTestId("task-chat-runner-activity-detail")).toHaveText(`${AGENTS}Worked`);
  expect(await six.innerText()).not.toMatch(REMOVED);
  await shot("4-finished-six-opened");

  // 2. A real file between two look-ups keeps its own line.
  await ask("Read the plan.", [...look("a"), { download: realFile }, ...look("b", PROJECTS)]);
  await settled();
  await openReply(turn);
  await expect.poll(() => rows(turn)).toEqual(["Looked something up", expect.stringMatching(/^Downloaded a file /),
    "Looked something up", "Check passed Fixture outcome"]);
  await shot("5-real-file");

  // A real file that the agent reads through the API's own file routes is still that file, not a look-up.
  await ask("Read the files through the API.", [
    ...look("a"),
    { tool: "save_api_response", as: "plan", args: { operationId: "GET /api/attachments/{attachmentId}/content", pathParams: { attachmentId: upload.id } } },
    fetchOf("plan"),
    { tool: "call_api", as: "scan", args: { operationId: "GET /api/assets/{assetId}/content", pathParams: { assetId: large.assetId } } },
    fetchOf("scan"), ...look("b", PROJECTS),
  ]);
  await settled();
  await openReply(turn);
  await expect.poll(async () => (await rows(turn)).map(row => /^(Saved a file|Downloaded a file|Called the Paperclip API)/.exec(row)?.[0] ?? row))
    .toEqual(["Looked something up", "Saved a file", "Downloaded a file", "Called the Paperclip API", "Downloaded a file",
      "Looked something up", "Check passed Fixture outcome"]);
  await shot("5b-files-through-the-api");

  // 3. A refused request, and a download that fails, each keep a row that says so. A later good try hides no failed one.
  await ask("Find the old task.", [
    ...look("a"), save("gone", TASK, "00000000-0000-4000-8000-000000000000"), save("b", PROJECTS),
    { download: "b", wrongHash: true }, fetchOf("b"), ...look("c"),
    // The other order: fetched, then a second try that fails.
    { download: "c", wrongHash: true },
  ]);
  await settled();
  await openReply(turn);
  await expect.poll(() => rows(turn)).toEqual(["Looked something up", "Looked something up · failed",
    "Looked something up · failed", "Looked up 2 things", "Looked something up · failed", "Check passed Fixture outcome"]);
  await turn.getByRole("button", { name: "Looked something up · failed" }).first().click();
  await expect(turn.getByTestId("task-chat-runner-activity-detail")).toHaveText(`${TASK}Failed (404)`);
  await shot("6-failed");

  // 4. A closed group with nothing but look-ups in it, in a running reply.
  await ask("Look twice.", [...look("a"), ...look("b", PROJECTS), { say: "Both are read." }, ...look("c"), { hold: "closed" }]);
  await reached("closed");
  await expect(turn.locator("[data-completed-summary]").first()).toHaveText("Looked things up", { timeout: 45_000 });
  await shot("7-closed-group");
  release("closed");
  await settled();

  // Two answers saved, and the first is fetched after the second: while it is, the reply is still looking something up.
  // The download's own entry in the activity log waits for this lock, so the download stays in progress.
  await ask("Fetch the first of two.", [save("a"), save("b", PROJECTS), { hold: "both" }, fetchOf("a"), { hold: "first" }]);
  await reached("both");
  await expect(liveLine).toHaveText("Looked something up", { timeout: 45_000 });
  await withLock((lock) => lock`lock table activity_log in exclusive mode`, async () => {
    release("both");
    await expect(liveLine).toHaveText("Looking something up", { timeout: 45_000 });
    await turn.getByTestId("task-chat-activity-phase-toggle").click();
    await expect.poll(() => rows(history)).toEqual(["Looked something up", "Looking something up"]);
    await shot("7b-fetching-the-first");
  });
  await reached("first");
  await expect.poll(() => rows(history), { timeout: 45_000 }).toEqual(["Looked up 2 things"]);
  release("first");
  await settled();

  // The same two answers, and the fetch of the first fails: the live line says so, not what the second one did.
  await ask("Fetch the first with a wrong hash.", [save("a"), save("b", PROJECTS), { download: "a", wrongHash: true }, { hold: "wrong" }]);
  await reached("wrong");
  await expect(liveLine).toHaveText("Looked something up · failed", { timeout: 45_000 });
  await shot("7c-first-fetch-failed");
  release("wrong");
  await settled();

  // The agent says something between a save and its download: the one line goes on under its words.
  await ask("Save, speak, fetch.", [save("a"), { say: "One moment." }, { hold: "said" }, fetchOf("a"), { hold: "spoken" }]);
  await reached("said");
  await expect(turn.getByText("One moment.")).toBeVisible({ timeout: 45_000 });
  await expect(liveLine).toHaveText("Looked something up");
  await withLock((lock) => lock`lock table activity_log in exclusive mode`, async () => {
    release("said");
    await expect(liveLine).toHaveText("Looking something up", { timeout: 45_000 });
    // One line for one look-up: the one above the words is gone.
    await expect(turn.locator('[data-testid="task-chat-activity-viewport"], [data-completed-summary]')).toHaveCount(1);
    await shot("7d-fetching-after-words");
  });
  await reached("spoken");
  await expect(liveLine).toHaveText("Looked something up", { timeout: 45_000 });
  release("spoken");
  await settled();
  // Words came between, so the finished reply has a line on each side of them. Neither opens to nothing, and how the
  // look-up ended is said once, at its fetch.
  await expect.poll(() => openFolds(turn), { timeout: 45_000 })
    .toEqual([["Started a look-up"], ["Looked something up", "Check passed Fixture outcome"]]);
  await shot("7e-finished-words-between");

  // The agent thinks between a save and its download: again no line of the finished reply opens to nothing. Then a
  // save that works and a fetch after its words that fails: "failed" stands once, at the fetch.
  await ask("Think, save, think, fetch.", [{ think: "I need the agents." }, save("a"), { think: "Now I read the file." },
    fetchOf("a"), { think: "I have them." }, save("b", PROJECTS), { say: "Fetching it." }, { download: "b", wrongHash: true }]);
  await settled();
  await expect.poll(() => openFolds(turn), { timeout: 45_000 })
    .toEqual([["Started a look-up"], ["Looked something up"], ["Started a look-up"],
      ["Looked something up · failed", "Check passed Fixture outcome"]]);
  await shot("7f-finished-thought-between");
  await page.setViewportSize({ width: 390, height: 844 });
  await page.reload();
  await expect.poll(() => openFolds(turn), { timeout: 45_000 })
    .toEqual([["Started a look-up"], ["Looked something up"], ["Started a look-up"],
      ["Looked something up · failed", "Check passed Fixture outcome"]]);
  await shot("7g-phone-thought-between");
  await page.setViewportSize({ width: 1280, height: 900 });

  // 5. A provider that also reports its own call of each tool draws the same lines.
  await ask("Look as the other providers do.", [...look("a"), ...look("b", PROJECTS), { download: realFile }, { say: "Read." }, ...look("c"), { hold: "native" }], true);
  await reached("native");
  await expect(turn.locator("[data-completed-summary]").first()).toHaveText("Used tools", { timeout: 45_000 });
  await turn.getByTestId("task-chat-activity-phase-toggle").first().click();
  await expect.poll(() => rows(turn.getByTestId("task-chat-runner-activity-list").first()))
    .toEqual(["Looked up 2 things", expect.stringMatching(/^Downloaded a file/)]);
  release("native");
  await settled();

  // 6. A phone.
  await page.setViewportSize({ width: 390, height: 844 });
  await page.reload();
  await expect(turn.getByText(`Answer ${replies}.`)).toBeVisible({ timeout: 45_000 });
  const first = page.getByTestId("task-chat-runner-turn").first();
  await first.scrollIntoViewIfNeeded();
  await openReply(first);
  await expect.poll(() => rows(first)).toEqual(["Looked up 6 things", "Check passed Fixture outcome"]);
  await first.getByRole("button", { name: "Looked up 6 things" }).click();
  await first.getByRole("list", { name: "Things looked up" }).getByRole("button").first().click();
  await shot("8-phone");
  await page.setViewportSize({ width: 1280, height: 900 });

  // The run log, read back through the server's own route: of a saved file it holds the ID and nothing else.
  const runs = await json(await request.get(`/api/companies/${company.id}/heartbeat-runs`)) as { id: string }[];
  const results: { apiOperationId: string; savedArtifactId?: string; data: unknown }[] = [];
  for (const run of runs) {
    const events = await json(await request.get(`/api/heartbeat-runs/${run.id}/events?limit=1000`)) as any[];
    results.push(...events.map(event => event.payload?.prpEvent?.payload?.item)
      .filter(item => item?.type === "tool_result" && item.result?.apiOperationId).map(item => item.result));
  }
  const saved = results.filter(result => result.savedArtifactId);
  expect(saved.length).toBeGreaterThan(10);
  for (const result of saved) {
    // Nothing else of the file: no name, address, size or hash.
    expect(Object.keys(result).sort()).toEqual(["apiOperationId", "apiPayloadRedacted", "apiPayloadSha256", "contentType",
      "data", "ok", "savedArtifactId", "status"]);
    expect(result.data).toBe("***REDACTED***");
  }

  // 7. "Show tools: Full": every call keeps its own row, in its old words.
  await page.getByTestId("task-chat-composer-model-label").last().click();
  await page.getByLabel("Show tools").selectOption("full");
  await page.keyboard.press("Escape");
  const second = page.getByTestId("task-chat-runner-turn").nth(1);
  await second.scrollIntoViewIfNeeded();
  await expect.poll(async () => (await rows(second)).map(row => /^(Saved a file|Downloaded a file|Check passed)/.exec(row)?.[0] ?? row))
    .toEqual(["Saved a file", "Downloaded a file", "Downloaded a file", "Saved a file", "Downloaded a file", "Check passed"]);
  await shot("9-full");
});

/** Holds a lock of the server's own database while `work` runs, to keep one step of a call from finishing. */
async function withLock(take: (lock: any) => Promise<unknown>, work: () => Promise<void>) {
  const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(
    JSON.parse(fs.readFileSync(path.join(root, "config.json"), "utf8")).database.connectionString, { max: 1 });
  const lock = await sql.reserve();
  try {
    await lock`begin`;
    await take(lock);
    await work();
  } finally {
    await lock`rollback`;
    lock.release();
    await sql.end();
  }
}

async function comments(request: APIRequestContext, issueId: string, agentId: string) {
  const all = await json(await request.get(`/api/issues/${issueId}/comments?order=asc`)) as { authorAgentId?: string; body: string }[];
  return all.filter(comment => comment.authorAgentId === agentId && comment.body.startsWith("Answer ")).length;
}

/** A finished reply keeps its work under one fold. */
async function openReply(turn: Locator) {
  const fold = turn.getByTestId("task-chat-turn-timeline").getByRole("button").first();
  await expect(fold).toBeVisible({ timeout: 45_000 });
  if (await fold.getAttribute("aria-expanded") !== "true") await fold.click();
}

/** Opens every line of the newest reply and reads the rows under each one. */
async function openFolds(turn: Locator) {
  const closed = turn.locator('[data-work-disclosure] > button[aria-expanded="false"]');
  await expect(turn.locator("[data-work-disclosure]").first()).toBeVisible({ timeout: 45_000 });
  while (await closed.count()) await closed.first().click();
  return Promise.all((await turn.locator("[data-work-disclosure]").all()).map(rows));
}

/** The words of each row, one string each; an opened row's own detail and list are not part of it. */
async function rows(scope: Locator) {
  return (await scope.locator("[data-activity-item-id], [data-activity-lookup-run]").evaluateAll(items => items
    .filter(item => !item.parentElement?.closest("[data-activity-lookup-run]") || item.parentElement.getAttribute("aria-label") === "Things looked up")
    .map(item => (item.querySelector(":scope > button, :scope > div") as HTMLElement).innerText.replace(/\s+/g, " ").trim())));
}
