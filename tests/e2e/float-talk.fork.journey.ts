import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import type { Locator, Page } from "@playwright/test";
import { expect, test, type Float } from "./float.shared";
import { openTask } from "./float.ways";

// The chat with an agent, and one task: what people read and write in them, and the Details beside a task. The agents
// are scripted (fixtures/agent-chat.mjs), and one test writes down answers with steps, as a model would have given them.
// Everything else is the product.

const SLOW = { timeout: 45_000 };
const onPhone = () => test.info().project.name === "phone";
const talk = (page: Page) => page.getByTestId("task-chat-scroller");
const field = (page: Page) => page.getByTestId("task-chat-composer-input").locator('[contenteditable="true"]');
const details = (page: Page) => page.getByRole("complementary", { name: "Details" });

/** On a phone, what one presses is as large as a finger. */
async function expectForFinger(target: Locator) {
  if (!onPhone()) return;
  const { width, height } = (await target.boundingBox())!;
  expect(Math.min(width, height)).toBeGreaterThanOrEqual(44);
}

/** Writes and sends. A message is on the screen before the server has it, so this waits for the server's answer. */
async function write(page: Page, text: string) {
  await field(page).fill(text);
  const answered = page.waitForResponse((response) => response.request().method() === "POST" && new URL(response.url()).pathname.endsWith("/comments"));
  await page.getByTestId("task-chat-composer-send").click();
  await answered;
}

/** The sidebar, once the names in it are there: they come a moment later and push the rows below them down. */
async function sidebar(page: Page, olgas = "Olga's Helper") {
  const rows = page.getByRole("navigation", { name: "Workspace navigation" });
  for (const name of ["Ina's Helper", "Mia's Helper", olgas]) await expect(rows.getByText(name, { exact: true })).toBeVisible(SLOW);
  return rows;
}

/** Opens a chat from the list of agents: in the sidebar of a computer, on a phone in what the button on top opens. */
async function openChat(page: Page, name = "Olga's Helper") {
  if (onPhone()) await page.getByRole("button", { name: /^Open sidebar|Smarties and recent tasks/ }).first().click(SLOW);
  // A number behind the name counts what one hasn't read.
  await (await sidebar(page, name)).getByRole("link", { name: new RegExp(`^${name}`) }).click();
}

async function openFromList(page: Page, title: string) {
  await openTask(page, title);
  await expect(page.getByRole("main").getByRole("heading", { name: title })).toBeVisible(SLOW);
}

/** Olga and Mia each get an agent of their own to chat with. A company without any agent opens on its setup instead. */
async function giveHelpers({ admin, owner, member, company }: Float, olgas = "Olga's Helper") {
  await admin.ok("PATCH", "/api/instance/settings/experimental", { enableAgentChat: true, enableClassicTaskInterface: false });
  const hire = (name: string) => admin.ok<{ id: string }>("POST", `/api/companies/${company.id}/agents`, {
    name, adapterType: "process",
    adapterConfig: { command: process.execPath, args: [path.resolve(import.meta.dirname, "fixtures/agent-chat.mjs")], graceSec: 1 },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
  });
  await hire("Ina's Helper"); // A company's first agent becomes its founder's.
  const helpers = { olga: await hire(olgas), mia: await hire("Mia's Helper") };
  await admin.ok("PUT", `/api/companies/${company.id}/primary-agents/${owner.id}`, { primaryAgentId: helpers.olga.id });
  await admin.ok("PUT", `/api/companies/${company.id}/primary-agents/${member.id}`, { primaryAgentId: helpers.mia.id });
  return helpers;
}

/** A task of Mia's with a project, a step and a file. */
async function makeTask({ member, admin, company }: Float) {
  const tasks = `/api/companies/${company.id}/issues`;
  const project = await admin.ok<{ id: string }>("POST", `/api/companies/${company.id}/projects`, { name: "Summer menu" });
  const task = await member.ok<{ id: string; identifier: string }>("POST", tasks, {
    title: "Choose the cakes", description: "Three cakes for the counter.", projectId: project.id, assigneeUserId: member.id, status: "in_progress",
  });
  await member.ok("POST", tasks, { title: "Ask the baker", parentId: task.id, projectId: project.id, status: "todo" });
  await member.ok("PUT", `/api/issues/${task.id}/documents/prices`, { title: "Prices", format: "markdown", body: "Lemon cake 3.50", baseRevisionId: null });
  return task;
}

test("a person asks in an empty chat and finds question and answer after a reload", async ({ float }) => {
  await giveHelpers(float);
  const page = await float.owner.open("/dashboard");
  await openChat(page);
  const main = page.getByRole("main");
  await expect(main.getByRole("heading", { name: "Olga's Helper" })).toBeVisible(SLOW);
  await expect(main.getByText("Nothing here yet. Ask anything.")).toBeVisible();
  if (!onPhone()) {
    // The empty field says whom one writes to, so no path on top repeats it. On a phone the name stands on top.
    await expect(main.getByText("Message Olga's Helper", { exact: true })).toBeVisible();
    await expect(page.getByRole("navigation", { name: "breadcrumb" })).toBeHidden();
  }

  await write(page, "How many cakes today?");
  const both = async () => {
    await expect(talk(page).getByText("How many cakes today?", { exact: true })).toBeVisible(SLOW);
    await expect(talk(page).getByText(/^Reply .*: How many cakes today\?$/)).toBeVisible(SLOW);
    // Who answered, and when.
    const who = talk(page).getByRole("link", { name: /^Olga's Helper .*\d/ });
    await expect(who).toBeVisible();
    await expectForFinger(who);
    await expectForFinger(talk(page).getByRole("button", { name: "Copy message" }).last());
    await expect(main.getByText("Nothing here yet.")).toHaveCount(0);
  };
  await both();
  await page.reload();
  await both();
});

test("answers with steps say who gave them and when they began, finished, failed and still running", async ({ float }) => {
  const { company, owner } = float;
  const { olga } = await giveHelpers(float);
  const chat = await owner.ok<{ id: string; conversationSessionGeneration: number }>("POST", `/api/companies/${company.id}/chats/${olga.id}`, {});
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
  const say = (at: Date, body: string, run?: string, part?: string) => sql`insert into issue_comments (company_id, issue_id, author_type, author_user_id, author_agent_id, created_by_run_id, client_request_id, body, created_at, updated_at)
    values (${company.id}, ${chat.id}, ${run ? "agent" : "user"}, ${run ? null : owner.id}, ${run ? olga.id : null}, ${run ?? null}, ${run ? `native-final:${run}:${part}` : null}, ${body}, ${at}, ${at})`;
  /** A question, and what the agent did and said about it. Returns when it began. */
  const answer = async (minutesAgo: number, question: string, status: string, told: { middle?: string; end?: string }) => {
    const run = randomUUID();
    const start = Date.now() - minutesAgo * 60_000;
    const at = (seconds: number) => new Date(start + seconds * 1000);
    await say(at(0), question);
    await sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, native_issue_id, runtime_mode, status, created_at, started_at, finished_at, updated_at, context_snapshot)
      values (${run}, ${company.id}, ${olga.id}, ${chat.id}, ${chat.id}, 'native', ${status}, ${at(1)}, ${at(1)}, ${status === "running" ? null : at(20)}, ${at(20)},
        ${sql.json({ issueId: chat.id, conversationSessionGeneration: chat.conversationSessionGeneration })})`;
    let seq = 0;
    const event = (seconds: number, eventType: string, itemId: string, payload: object) => sql`insert into heartbeat_run_events (company_id, agent_id, run_id, seq, event_type, created_at, payload)
      values (${company.id}, ${olga.id}, ${run}, ${++seq}, ${eventType}, ${at(seconds)}, ${sql.json({ prpEvent: {
        schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType, runId: run, emittedAt: at(seconds).toISOString(), itemId, payload } })})`;
    const step = async (seconds: number, id: string) => {
      await event(seconds, "item.started", id, { item: { type: "tool_use", id, name: "bash", input: { command: "count cakes" }, startedAt: at(seconds).toISOString() } });
      await event(seconds + 1, "item.completed", id, { item: { type: "tool_result", id, tool_use_id: id, name: "bash", result: "12" } });
    };
    await step(2, "first");
    if (told.middle) {
      await event(5, "item.completed", "middle", { kind: "agentMessage", text: told.middle });
      await say(at(6), told.middle, run, "middle");
      await step(8, "second");
    }
    if (told.end) {
      await event(19, "item.completed", "end", { kind: "agentMessage", text: told.end });
      await say(at(20), told.end, run, "end");
    }
    return at(1).toISOString();
  };
  try {
    // The steps come from Paperclip's own runner. Nothing wakes this agent, so no model is ever called.
    await sql`update agents set adapter_type = 'paperclip_runner', adapter_config = ${sql.json({ provider: "codex" })} where id = ${olga.id}`;
    const began = [
      await answer(50, "How many cakes are there?", "succeeded", { end: "Twelve." }),
      await answer(40, "And tomorrow?", "succeeded", { middle: "I am counting.", end: "Ten." }),
      await answer(30, "And on Sunday?", "failed", { middle: "I will look." }),
      await answer(1, "And on Monday?", "running", { middle: "One moment." }),
    ];
    const page = await owner.open("/dashboard");
    await openChat(page);
    for (const words of ["Twelve.", "Ten.", "I will look.", "One moment."]) await expect(talk(page).getByText(words, { exact: true })).toBeVisible(SLOW);
    const names = talk(page).getByRole("link", { name: /^Olga's Helper/ });
    await expect(names).toHaveText(began.map(() => /^Olga's Helper.*\d/));
    for (const [index, when] of began.entries()) await expect(names.nth(index).locator("time")).toHaveAttribute("datetime", when);
    // What it did is there to open.
    await talk(page).getByRole("button", { name: "Bash" }).click();
    await expect(talk(page).getByText("count cakes", { exact: true })).toBeVisible();
  } finally {
    // The run that "goes on" has no process behind it: it ends in the database, where it was made.
    await sql`update heartbeat_runs set status = 'cancelled', finished_at = now() where company_id = ${company.id} and status = 'running'`.finally(() => sql.end());
  }
});

test("a message sent during an answer waits, also after a reload, and its writer can take it back", async ({ float }) => {
  await giveHelpers(float);
  const page = await float.owner.open("/dashboard");
  await openChat(page);
  await write(page, `fixture:${Buffer.from(JSON.stringify({ action: "hold" })).toString("base64url")}`);
  await expect(talk(page).getByText("Provider is streaming and ready to stop.")).toBeVisible(SLOW);

  await write(page, "And the lemon one?");
  const now = talk(page).getByRole("button", { name: "Stop this reply and answer this message now" });
  await expect(now).toBeVisible(SLOW);
  await page.reload();
  await expect(talk(page).getByText("And the lemon one?", { exact: true })).toBeVisible(SLOW);
  await expect(now).toBeVisible(SLOW);
  // Its writer thinks better of it, then stops the answer too.
  await talk(page).getByRole("button", { name: "Delete message" }).click();
  await expect(talk(page).getByText("And the lemon one?", { exact: true })).toHaveCount(0);
  await page.getByRole("main").getByRole("button", { name: "Stop", exact: true }).click();
  await expect(page.getByTestId("task-chat-composer-send")).toBeVisible(SLOW);
  await page.reload();
  await expect(talk(page).getByText("Provider is streaming and ready to stop.")).toBeVisible(SLOW);
  await expect(talk(page).getByText("And the lemon one?", { exact: true })).toHaveCount(0);
});

test("somebody else reads a chat along and cannot write in it", async ({ float }) => {
  const { company, owner, member } = float;
  const { olga } = await giveHelpers(float);
  const chat = await owner.ok<{ id: string }>("POST", `/api/companies/${company.id}/chats/${olga.id}`, {});
  await owner.ok("POST", `/api/issues/${chat.id}/comments`, { body: "How many cakes today?", clientRequestId: randomUUID() });

  const page = await member.open("/dashboard");
  await openChat(page);
  const asked = talk(page).getByText("How many cakes today?", { exact: true });
  const answered = talk(page).getByText(/^Reply .*: How many cakes today\?$/);
  await expect(asked).toBeVisible(SLOW);
  await expect(answered).toBeVisible(SLOW);
  // It looks as it does to her: what she wrote stands on the right, without her name, and the answer on the left.
  await expect(talk(page).getByTestId("task-chat-human-identity")).toHaveCount(0);
  expect((await asked.boundingBox())!.x).toBeGreaterThan((await answered.boundingBox())!.x);
  // The line stands below the conversation, where the field would be.
  const line = page.getByRole("main").getByText("Only Olga Owner writes here. You can read along.");
  await expect(line).toBeVisible();
  expect((await line.boundingBox())!.y).toBeGreaterThan((await answered.boundingBox())!.y);
  await expect(field(page)).toHaveCount(0);
  expect(await member.status("POST", `/api/issues/${chat.id}/comments`, { body: "Ten, I think.", clientRequestId: randomUUID() })).toBe(403);
});

test("a person reads a task's details, changes its status and writes, and all of it is saved", async ({ float }) => {
  await giveHelpers(float);
  const task = await makeTask(float);
  const page = await float.member.open("/dashboard");
  const added = await page.request.post(`/api/companies/${float.company.id}/issues/${task.id}/attachments`, {
    headers: { origin: new URL(page.url()).origin },
    multipart: { file: { name: "cakes.txt", mimeType: "text/plain", buffer: Buffer.from("Lemon, plum, almond") } },
  });
  expect(added.ok()).toBe(true);
  await openFromList(page, "Choose the cakes");
  const list = onPhone() ? page.getByRole("dialog", { name: "Task side panel" }) : details(page);
  const panel = page.getByRole("region", { name: "Side panel" });
  const properties = page.getByRole("button", { name: "Properties", exact: true });
  const closePanel = page.getByRole("button", { name: "Close side panel" });
  if (onPhone()) {
    // No room beside the conversation: one button on the task's card opens the full list, and the top has no second one.
    await expect(details(page)).toHaveCount(0);
    await expect(page.getByRole("button", { name: /^(Show|Hide) (details|properties)$/ })).toHaveCount(0);
    await expectForFinger(properties);
    for (const name of [/^Change status/, "Open title and text", "More task actions"]) await expectForFinger(page.getByTestId("issue-detail-header").getByRole("button", { name }));
    await expectForFinger(talk(page).getByRole("link", { name: "Open prices.md" }));
    // Closing the list gives the keyboard back to the button that opened it.
    await properties.press("Enter");
    await expect(closePanel).toBeVisible();
    await page.keyboard.press("Escape");
    await expect(properties).toBeFocused();
    await properties.click();
  } else {
    for (const words of ["In Progress", "Summer menu", "Mia Member", "Ask the baker", "Prices", "cakes.txt", task.identifier]) await expect(details(page)).toContainText(words);
    await expect(page.getByRole("navigation", { name: "breadcrumb" })).toBeHidden();
    // They stand beside the conversation, at the top.
    const [beside, own] = [(await details(page).boundingBox())!, (await field(page).boundingBox())!];
    expect(beside.x).toBeGreaterThan(own.x + own.width);
    expect(beside.y).toBeLessThan(own.y / 2);
    // They cover nothing: the last button of the task's card can be pressed.
    await page.getByRole("button", { name: "More task actions" }).click();
    await page.keyboard.press("Escape");
    await page.getByRole("button", { name: "Hide details", exact: true }).click();
    await expect(details(page)).toHaveCount(0);
    await page.getByRole("button", { name: "Show details", exact: true }).click();
  }
  await expect(list.getByRole("button", { name: "Change status (current: In Progress)" })).toBeVisible(SLOW);
  await list.getByRole("button", { name: /^Change status/ }).click();
  await page.getByRole("button", { name: "Done Done" }).click();
  await expect(list.getByRole("button", { name: "Change status (current: Done)" })).toBeVisible(SLOW);
  if (onPhone()) await closePanel.click();
  await write(page, "Lemon, plum and almond.");
  await expect(talk(page).getByText("Lemon, plum and almond.")).toBeVisible(SLOW);

  await page.reload();
  await expect(talk(page).getByText("Lemon, plum and almond.")).toBeVisible(SLOW);
  await expect(talk(page).getByRole("button", { name: "Change status (current: Done)" })).toBeVisible();

  if (onPhone()) await properties.click();
  else {
    // The full list and a file open in the side panel, which takes the place of the Details. The keyboard goes along,
    // and comes back to the same row.
    for (const [row, inside] of [
      [list.getByRole("button", { name: "All details" }), panel.getByRole("button", { name: "Change status (current: Done)" })],
      [list.getByRole("link", { name: "Prices" }), panel.getByText("Lemon cake 3.50")],
      [list.getByRole("button", { name: "cakes.txt" }), panel.getByText("Lemon, plum, almond")],
      // After a file, it's still the full list.
      [list.getByRole("button", { name: "All details" }), panel.getByRole("button", { name: "Change status (current: Done)" })],
    ] as const) {
      await row.press("Enter");
      await expect(inside).toBeVisible(SLOW);
      await expect(panel).toBeFocused();
      await expect(details(page)).toHaveCount(0);
      await closePanel.press("Enter");
      await expect(row).toBeFocused();
    }
  }
  // On to the step. The Details say its state to somebody who only hears them.
  await list.getByRole("link", { name: onPhone() ? /Ask the baker$/ : /^Todo\s+Ask the baker$/ }).click();
  if (onPhone()) await closePanel.click();
  await expect(page.getByRole("main").getByRole("heading", { name: "Ask the baker" })).toBeVisible(SLOW);
});

test("with long names, large letters and a card of another color the words stay readable", async ({ float }) => {
  const { admin, member, company } = float;
  await giveHelpers(float);
  const long = "Customer letters and late deliveries for every shop in the whole of the country";
  const agent = await admin.ok<{ id: string }>("POST", `/api/companies/${company.id}/agents`, {
    name: long, adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", "0"] }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
  });
  const project = await admin.ok<{ id: string }>("POST", `/api/companies/${company.id}/projects`, { name: `Everything about ${long}` });
  await member.ok("POST", `/api/companies/${company.id}/issues`, { title: "Answer the letters", projectId: project.id, assigneeAgentId: agent.id, status: "todo" });
  const page = await member.open("/dashboard");
  await openFromList(page, "Answer the letters");
  if (!onPhone()) {
    // A long name gets a line of its own.
    for (const name of await details(page).locator("dd").getByRole("link").all()) expect((await name.boundingBox())!.width).toBeGreaterThan(200);
  }
  // As in a browser whose smallest letters are set to 32 px, with a theme whose cards have a color of their own.
  await page.addStyleTag({ content: "* { font-size: 32px !important; } .fl-details { --card-foreground: rgb(1, 2, 3); }" });
  if (!onPhone()) {
    for (const words of [details(page), details(page).getByRole("button", { name: /^Change status/ })]) await expect(words).toHaveCSS("color", "rgb(1, 2, 3)");
    const cut = () => details(page).evaluate((box) => [...box.querySelectorAll("h3, a, dd span, dd button, .fl-details-row > span")]
      .filter((word) => word.clientHeight < 32 || word.scrollHeight > word.clientHeight + 1 || word.getBoundingClientRect().right > box.getBoundingClientRect().right)
      .map((word) => word.textContent));
    await expect.poll(cut).toEqual([]);
    const hint = page.getByRole("main").getByText(`Message ${long}`, { exact: true });
    expect((await hint.boundingBox())!.height, "the hint is one line").toBeLessThan(64);
  }
  await field(page).fill("The first one is from Monday.");
  const own = (await field(page).boundingBox())!;
  expect(own.width).toBeGreaterThan(100);
  expect(own.height).toBeGreaterThanOrEqual(32);
});

test("with long names and large letters on a small screen, a chat's words and times stay in sight", async ({ float }) => {
  const { owner, member, company } = float;
  const helper = "Oberdonaudampfschifffahrtsgesellschaftsbackstube and its letters";
  const { olga } = await giveHelpers(float, helper);
  const long = "Oberdonaudampfschifffahrtsgesellschaftskapitän Bartholomew Featherstonehaugh";
  await owner.ok("PATCH", "/api/auth/profile", { name: long });
  const chat = await owner.ok<{ id: string }>("POST", `/api/companies/${company.id}/chats/${olga.id}`, {});
  await owner.ok("POST", `/api/issues/${chat.id}/comments`, { body: "How many cakes today?", clientRequestId: randomUUID() });
  const task = await member.ok<{ id: string }>("POST", `/api/companies/${company.id}/issues`, { title: "Wash the trays", status: "todo" });
  await owner.ok("POST", `/api/issues/${task.id}/comments`, { body: "The big ones first." });
  // A program of the owner's writes too, and signs with its own name.
  await owner.ok("PATCH", `/api/companies/${company.id}/agent-identity-policy`, { agentIdentityPolicy: "delegated_profiles" });
  const theirs = await owner.open("/dashboard");
  const sent = await theirs.request.post(`/api/issues/${task.id}/comments`, {
    headers: { origin: new URL(theirs.url()).origin, "x-paperclip-actor-profile": "release-notes" },
    data: { body: "Then the small ones." },
  });
  expect(sent.ok(), await sent.text()).toBe(true);
  const page = await member.open("/dashboard");
  await openChat(page, helper);
  // A theme may center what stands in the field's place.
  await page.addStyleTag({
    content: '[data-ui-float][data-float-talk] [data-testid="task-chat-thread"] > .mx-auto:not(.task-chat-composer-dock, [data-reserves-dock]) > p[role="status"] { display: flex; align-items: center; }',
  });
  if (onPhone()) await page.setViewportSize({ width: 320, height: 568 });
  const answer = talk(page).getByText(/^Reply .*: How many cakes today\?$/);
  await expect(answer).toBeVisible(SLOW);
  const line = page.getByRole("main").getByText(`Only ${long} writes here. You can read along.`);
  await expect(line).toBeVisible();
  for (const letters of ["", "* { font-size: 32px !important; }"]) {
    if (letters) await page.addStyleTag({ content: letters });
    // When an answer began is read after its name. Nobody can move this page sideways, so the test doesn't either.
    const time = talk(page).locator("[data-float-turn-time]").last();
    const { x, width } = (await time.boundingBox())!;
    expect(x + width).toBeLessThanOrEqual(page.viewportSize()!.width);
    // The time doesn't squeeze the name into a narrow column.
    expect((await talk(page).getByText(helper).last().boundingBox())!.width).toBeGreaterThan(150);
    // The line that says who writes leaves the conversation its room, and all of it can be read.
    const room = (await talk(page).boundingBox())!;
    expect(room.height, "room for the conversation").toBeGreaterThanOrEqual(150);
    const start = await line.evaluate((words) => {
      words.scrollTop = 0;
      const range = document.createRange();
      range.selectNodeContents(words);
      return range.getClientRects()[0]!.top - words.getBoundingClientRect().top;
    });
    expect(start, "the line's beginning can be reached").toBeGreaterThanOrEqual(0);
    await line.evaluate((words) => { words.scrollTop = words.scrollHeight; });
    const end = await line.evaluate((words) => {
      const range = document.createRange();
      range.selectNodeContents(words);
      const rows = [...range.getClientRects()], box = words.getBoundingClientRect();
      return { right: rows.every((row) => row.right <= innerWidth), bottom: rows.at(-1)!.bottom <= Math.min(box.bottom, innerHeight) + 1 };
    });
    expect(end).toEqual({ right: true, bottom: true });
  }
  // So does a person's name on a task, with its time.
  await page.goto(float.url(`/issues/${task.id}`));
  await expect(talk(page).getByText("The big ones first.")).toBeVisible(SLOW);
  const who = talk(page).getByTestId("task-chat-human-identity");
  const person = who.filter({ has: page.getByTitle(long) }), program = who.filter({ has: page.getByTestId("comment-actor-profile") });
  await expect(program).toBeVisible();
  for (const letters of ["", "* { font-size: 32px !important; }"]) {
    if (letters) await page.addStyleTag({ content: letters });
    const name = program.getByText("release-notes", { exact: true }), via = program.getByText(`via ${long}`);
    for (const words of [person.getByTitle(long), person.locator("[data-float-turn-time]"), name, via, program.locator("[data-float-turn-time]")]) {
      const { x, width } = (await words.boundingBox())!;
      expect(x).toBeGreaterThanOrEqual(0);
      expect(x + width).toBeLessThanOrEqual(page.viewportSize()!.width);
    }
    // The program's own name is whole, and one sees for whom it writes.
    if (!letters) expect(await name.evaluate((e) => e.scrollWidth - e.clientWidth), "the program's name is cut").toBeLessThanOrEqual(0);
    expect((await name.boundingBox())!.width).toBeGreaterThan(80);
    expect((await via.boundingBox())!.width).toBeGreaterThan(80);
  }
});

test("a task without messages says so, and the first one stays", async ({ float }) => {
  const { company, member } = float;
  await giveHelpers(float);
  await member.ok("POST", `/api/companies/${company.id}/issues`, { title: "Wash the trays", status: "todo" });
  const page = await member.open("/dashboard");
  await openFromList(page, "Wash the trays");
  const empty = page.getByRole("main").getByText("Nothing here yet");
  await expect(empty).toBeVisible();
  await write(page, "They are in the sink.");
  await expect(talk(page).getByText("They are in the sink.")).toBeVisible(SLOW);
  await expect(empty).toHaveCount(0);
  await page.reload();
  await expect(talk(page).getByText("They are in the sink.")).toBeVisible(SLOW);
});

test("a reader sees a task and its details, and a refused message is not lost", async ({ float }) => {
  const { company, owner, reader, member } = float;
  await giveHelpers(float);
  const task = await makeTask(float);
  await member.ok("POST", `/api/issues/${task.id}/comments`, { body: "Something with plums, maybe." });
  // A program of hers writes too, and signs with its own name.
  await owner.ok("PATCH", `/api/companies/${company.id}/agent-identity-policy`, { agentIdentityPolicy: "delegated_profiles" });
  const hers = await member.open("/dashboard");
  const sent = await hers.request.post(`/api/issues/${task.id}/comments`, {
    headers: { origin: new URL(hers.url()).origin, "x-paperclip-actor-profile": "till" },
    data: { body: "Twelve plum cakes sold." },
  });
  expect(sent.ok(), await sent.text()).toBe(true);
  const page = await reader.open("/dashboard");
  await openFromList(page, "Choose the cakes");
  // Somebody else's words on a task say whose they are, and when they were written.
  await expect(talk(page).getByText("Something with plums, maybe.")).toBeVisible(SLOW);
  await expect(talk(page).getByTestId("task-chat-human-identity")).toHaveText([/Mia Member.*\d/, /till.*\d:\d\d/]);
  if (!onPhone()) await expect(details(page)).toContainText("Mia Member");
  await write(page, "I would take lemon.");
  await expect(page.getByRole("main").getByRole("alert")).toHaveText("Viewer access is read-only");
  await expect(field(page)).toHaveText("I would take lemon.");
  await expect(talk(page).getByText("I would take lemon.")).toHaveCount(0);
  expect(await reader.status("PATCH", `/api/issues/${task.id}`, { status: "done" })).toBe(403);
});
