import fs from "node:fs";
import path from "node:path";
import type { Page } from "@playwright/test";
import { expect, test, type Float, type Person } from "./float.shared";

// What an agent does now, at the foot of its running turn. A person writes to their agent and watches it start, think,
// run commands and answer; waits for it while it is busy; stops it. The server, its Runner and the people are real: only
// the Codex program behind the Runner is scripted, and each test writes down the turn it works through.
//   pnpm exec playwright test --config tests/e2e/playwright-float-live.config.ts [--project phone]
// LIVE_ACTIVITY_PICTURES=<folder> saves a picture at each place a person looks at.

const dir = process.env.PAPERCLIP_LIVE_ACTIVITY_DIR!;
const pictures = process.env.LIVE_ACTIVITY_PICTURES;
const SLOW = { timeout: 60_000 };
const onPhone = () => test.info().project.name === "phone";
const live = (page: Page) => page.getByTestId("live-activity");
const talk = (page: Page) => page.getByTestId("task-chat-scroller");
const field = (page: Page) => page.getByTestId("task-chat-composer-input").locator('[contenteditable="true"]');
const note = "Your message is in. No need to send it again";
const script = (turn: object[]) => fs.writeFileSync(path.join(dir, "turn.json"), JSON.stringify(turn));
const picture = async (page: Page, name: string) => { if (pictures) await page.screenshot({ path: path.join(pictures, `${test.info().project.name}-${name}.png`) }); };

async function write(page: Page, text: string) {
  await field(page).waitFor(SLOW);
  await field(page).fill(text);
  await page.getByTestId("task-chat-composer-send").click();
}

/** Olga's own agent. A company's first agent becomes its founder's, so Ina's comes before it. */
async function hire({ admin, owner, company }: Float, heartbeat: object = {}) {
  await admin.ok("PATCH", "/api/instance/settings/experimental", { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true });
  const agents = `/api/companies/${company.id}/agents`;
  await admin.ok("POST", agents, { name: "Ina's Helper", adapterType: "process", adapterConfig: { command: "true" }, runtimeConfig: { heartbeat: { enabled: false } } });
  fs.rmSync(path.join(dir, "verified"), { force: true });
  const agent = await admin.ok<{ id: string }>("POST", agents, {
    name: "Shop lead", role: "engineer", adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, ...heartbeat } },
  });
  await admin.ok("PUT", `/api/companies/${company.id}/primary-agents/${owner.id}`, { primaryAgentId: agent.id });
  await expect.poll(() => fs.existsSync(path.join(dir, "verified")), SLOW).toBe(true);
  return agent;
}

type Seen = { at: number; words: string | null; wait: string | null; totals: string; seconds: string };
/** Everything the activity says, frame by frame, and which start steps the page received. */
async function watch(who: Person, address: string) {
  const page = await who.open("/dashboard");
  const received: { type: string; at: number; payload: Record<string, string | null> }[] = [];
  page.on("websocket", (socket) => socket.on("framereceived", ({ payload }) => {
    const event = JSON.parse(String(payload)) as { type?: string; payload: Record<string, string | null> };
    if (event.type?.startsWith("heartbeat.run.startup_")) received.push({ type: event.type, at: Date.now(), payload: event.payload });
  }));
  await page.addInitScript(() => {
    const seen: Seen[] = (window as unknown as { seen: Seen[] }).seen = [];
    let was = "";
    const look = () => {
      const activity = document.querySelector('[data-testid="live-activity"]');
      const text = (selector: string) => activity?.querySelector(selector)?.textContent?.trim() ?? null;
      const now = activity && { words: text('[data-testid="task-chat-activity-viewport"] > span:last-child'), wait: text('[role="status"]'),
        totals: text('[data-testid="live-activity-totals"]') ?? "", seconds: text(".fl-live-seconds") ?? "" };
      const key = JSON.stringify(now);
      if (now && key !== was) seen.push({ at: Date.now(), ...now });
      was = key;
      requestAnimationFrame(look);
    };
    look();
  });
  await who.open(address);
  await field(page).waitFor(SLOW);
  return { page, received, seen: () => page.evaluate(() => (window as unknown as { seen: Seen[] }).seen) };
}
const inOrder = (seen: Seen[]) => seen.flatMap((one, index) => one.words && one.words !== seen[index - 1]?.words ? [one] : []);

const STAGES: Record<string, RegExp> = { getting_ready: /^Getting ready$/, starting_environment: /^Waking up$/, preparing_workspace: /^Preparing workspace$/,
  restoring_session: /^Restoring session$/, connecting_tools: /^Connecting tools$/, starting_agent: /^(Starting agent|Resuming session)$/ };

test("a person sees each step while the agent works, and three totals that stay", async ({ float }) => {
  const agent = await hire(float);
  script([
    { think: "Compare it with yesterday.", for: 2000 },
    { say: "I’ll try it on a test order first." },
    { wait: 1200, command: "git diff yesterday", for: 1500, output: "provider: yesterday\n" },
    { command: "npm test checkout", for: 7000, pieces: 4, output: "✓ cart keeps its items\n".repeat(40), beside: true },
    { wait: 900, command: "cat checkout/pay.ts", for: 900, output: "x".repeat(900) },
    { wait: 7000, think: "All pass.", for: 1200 },
    { wait: 900, say: "Nothing breaks if we switch back.\n\nNothing is live yet.", final: true },
  ]);
  const { page, received, seen } = await watch(float.owner, `/chats/${agent.id}`);
  await write(page, "Can we switch the shop back?");

  const activity = live(page);
  await expect(activity).toContainText("Running npm test checkout", SLOW);
  await expect(activity.getByTestId("live-activity-line")).toHaveCSS("height", "16px");
  await picture(page, "work");
  // One Stop, in the lower row, and no line over the field any more.
  await expect(page.getByRole("button", { name: "Stop", exact: true })).toHaveCount(1);
  await expect(page.getByTestId("task-chat-status-line")).toHaveCount(0);
  // The steps so far are behind the upper row. Nothing piles up over it.
  const step = talk(page).getByRole("list", { name: "Activity history" }).getByText("git diff yesterday");
  await expect(step).toHaveCount(0);
  await activity.getByRole("button", { name: "Show the steps so far" }).click();
  await expect(step).toBeVisible();
  await picture(page, "open");
  await activity.getByRole("button", { name: "Hide the steps so far" }).click();
  await expect(step).toHaveCount(0);

  const answer = talk(page).getByText("Nothing is live yet.");
  await expect(answer).toBeVisible(SLOW);
  await expect(activity).toHaveCount(0);
  const totals = talk(page).getByTestId("live-activity-totals");
  await expect(totals).toHaveText(/^Worked for \d+s\s+Tools called 3\s+Transferred 4\.8 KB\s*$/);
  const said = (await totals.textContent())!;
  await picture(page, "done");

  // The start: each step the page received that lasted 300 ms or more got its words, in order, and none came twice.
  const log = await seen();
  const words = inOrder(log).map((one) => one.words!);
  const begins = received.filter(({ type, payload }) => type === "heartbeat.run.startup_stage" && Date.parse(payload.updatedAt!) >= log[0]!.at - 2_000)
    .filter(({ payload }, index, all) => payload.stage !== all[index - 1]?.payload.stage);
  const long = begins.flatMap(({ payload }, index) => payload.stage && begins[index + 1] &&
    Date.parse(begins[index + 1]!.payload.updatedAt!) - Date.parse(payload.updatedAt!) >= 300 ? [payload.stage] : []);
  const start = words.filter((word) => Object.values(STAGES).some((stage) => stage.test(word)));
  console.log(`start steps received: ${begins.map(({ payload }) => payload.stage ?? "over").join(", ")}; 300 ms or longer: ${long.join(", ")}; words: ${start.join(", ")}`);
  expect(new Set(start).size).toBe(start.length);
  const order = Object.values(STAGES);
  const places = start.map((word) => order.findIndex((stage) => stage.test(word)));
  expect(places).toEqual([...places].sort((a, b) => a - b));
  for (const stage of long.filter((stage) => stage !== "starting_environment")) expect(start.some((word) => STAGES[stage]!.test(word)), stage).toBe(true);
  // Every timed step of the server came on its own, at the moment it began.
  const steps = received.filter(({ type }) => type === "heartbeat.run.startup_step");
  expect(steps.length).toBeGreaterThan(5);
  for (const { at, payload } of steps) expect(at - Date.parse(payload.startedAt!)).toBeLessThan(2_000);

  // The work: what ran, in order; "Writing the next step" only once the thinking had ended; at most three a second.
  // What it writes in between comes in one piece, so it may be over before anybody could read that it writes.
  const work = words.slice(words.indexOf("Thinking")).filter((word) => !/^Writing( the answer)?$/.test(word));
  expect(work).toEqual(["Thinking", "Writing the next step", "Running git diff yesterday", "Thinking", "Running npm test checkout", "Running cat checkout/pay.ts",
    "Running npm test checkout", "Thinking", "Writing the next step"]);
  const rolls = inOrder(log);
  for (const [index, one] of rolls.entries()) if (index >= 3) expect(one.at - rolls[index - 3]!.at, one.words!).toBeGreaterThan(850);
  expect(log.some((one) => one.words === "Running npm test checkout" && one.seconds === "2s")).toBe(true);
  expect(log.every((one) => !/…|\.\.\./.test(`${one.words}${one.wait}`))).toBe(true);

  // The same numbers after a reload, from what the server kept.
  await page.reload();
  await expect(answer).toBeVisible(SLOW);
  // Until the run itself has ended the answer's own end isn't proven, and no number stands there. Then all three are back.
  await expect(totals).toHaveText(said, SLOW);
  await picture(page, "reload");
});

test("a person waits for a busy agent, knows that the message is in, and takes it back", async ({ float }) => {
  const { owner, member, company } = float;
  const agent = await hire(float, { maxConcurrentRuns: 1 });
  script([{ command: "npm run long", for: 25_000, output: "ok\n" }, { say: "That took a while.", final: true }]);
  const task = await owner.ok<{ id: string; identifier: string }>("POST", `/api/companies/${company.id}/issues`,
    { title: "Count the cakes", description: "All of them.", status: "todo", assigneeAgentId: agent.id });
  const runs = async () => JSON.stringify(await owner.ok("GET", `/api/issues/${task.id}/live-runs`));
  await expect.poll(runs, SLOW).toContain('"running"');
  const { page, seen } = await watch(owner, `/chats/${agent.id}`);
  await write(page, "Are you there?");

  const wait = live(page).getByRole("status");
  await expect(wait).toHaveText("Waiting: your agent is finishing another task", SLOW);
  await expect(live(page)).toContainText(note);
  // The whole sentence can be read, also in the narrowest window, and no number stands there before the run starts.
  const size = page.viewportSize()!;
  for (const width of onPhone() ? [size.width, 320] : [size.width]) {
    await page.setViewportSize({ width, height: size.height });
    expect(await wait.evaluate((element) => [...element.querySelectorAll("*"), element].every((part) => part.scrollWidth <= part.clientWidth + 1 || part instanceof SVGElement))).toBe(true);
    await picture(page, `wait-${width}`);
  }
  await page.setViewportSize(size);
  await expect(live(page).getByTestId("live-activity-totals")).toHaveCount(0);
  expect((await seen()).some((one) => /\d/.test(one.totals))).toBe(false);

  // Somebody else who watches the task didn't write that message, and isn't told that it's in.
  const other = await member.open(`/issues/${task.identifier}`);
  await expect(live(other)).toContainText("Running npm run long", SLOW);
  await expect(live(other)).not.toContainText(note);
  await picture(other, "somebody-else");

  // Stop before the start gives the message back.
  await live(page).getByRole("button", { name: "Stop" }).click();
  await expect(live(page)).toHaveCount(0, SLOW);
  await expect(field(page)).toHaveText("Are you there?");
  await picture(page, "taken-back");
});

test("a second try names its steps like the first, somebody further up still sees the work, and Stop ends it with its totals", async ({ float }) => {
  const agent = await hire(float);
  script([{ think: "Hm.", for: 800 }, { say: Array.from({ length: 60 }, (_, i) => `${i + 1}. Order ${i + 1} goes through.`).join("\n") },
    { wait: 500, command: "npm test", for: 40_000, output: "ok\n" }, { say: "Done.", final: true }]);
  const { page, seen } = await watch(float.owner, `/chats/${agent.id}`);
  fs.writeFileSync(path.join(dir, "crash"), "");
  await write(page, "Please try it.");
  await expect(live(page)).toContainText("Running npm test", { timeout: 150_000 });
  const words = inOrder(await seen()).map((one) => one.words!);
  // The first try broke off while it thought. What came after it is the second one.
  const second = words.slice(words.indexOf("Thinking") + 1);
  console.log(`words of both tries: ${words.join(", ")}`);
  expect(second.some((word) => /^(Starting agent|Resuming session|Preparing workspace)$/.test(word))).toBe(true);

  // For somebody who reads further up, the way back to the end says what the agent does.
  const { width } = page.viewportSize()!;
  await page.mouse.move(width * 0.6, 300);
  await page.mouse.wheel(0, -900);
  const back = page.getByRole("button", { name: "Scroll to latest" });
  await expect(back).toContainText("Running npm test");
  await expect(live(page)).not.toBeInViewport();
  await picture(page, "further-up");
  await back.click();
  await expect(live(page)).toBeInViewport();
  await expect(back).toHaveCount(0);

  await live(page).getByRole("button", { name: "Stop" }).click();
  await expect(talk(page).getByText(/^Stopped after/)).toBeVisible(SLOW);
  await expect(live(page)).toHaveCount(0);
  await expect(talk(page).getByTestId("live-activity-totals").last()).toHaveText(/^Stopped after .*Tools called 1/);
  await picture(page, "stopped");
});

test("Stop keeps the next message in the field, says why it is refused, and is always in reach", async ({ float }) => {
  const { owner, reader, company } = float;
  const agent = await hire(float);
  script([{ command: "npm run check", for: 1_500, output: "x".repeat(4_000) }, { command: "npm run long", for: 120_000, output: "ok\n" }, { say: "Done.", final: true }]);
  const task = await owner.ok<{ id: string; identifier: string }>("POST", `/api/companies/${company.id}/issues`,
    { title: "Check the till", description: "All of it.", status: "todo", assigneeAgentId: agent.id });
  const address = `/issues/${task.identifier}`;
  const page = await owner.open(address);
  await expect(live(page)).toContainText("Running npm run long", { timeout: 150_000 });

  // Somebody who may only read presses Stop. The server refuses, and the page says so.
  const other = await reader.open(address);
  await live(other).getByRole("button", { name: "Stop" }).click(SLOW);
  await expect(other.getByRole("alert").filter({ hasText: "read-only" })).toBeVisible(SLOW);
  await picture(other, "refused");

  // A low window with large letters: the row at the foot has no room, so the field shows its Stop.
  const size = page.viewportSize()!;
  if (onPhone()) {
    const letters = await page.addStyleTag({ content: "* { font-size: 32px !important; }" });
    for (const height of [568, 650]) {
      await page.setViewportSize({ width: 320, height });
      await page.getByTestId("task-chat-composer-stop").click({ trial: true });
      await picture(page, `large-${height}`);
    }
    await letters.evaluate((element) => (element as HTMLElement).remove());
    await page.setViewportSize(size);
  }
  await expect(page.getByTestId("task-chat-composer-stop")).toHaveCount(0);
  await expect(page.getByRole("button", { name: "Stop", exact: true })).toHaveCount(1);

  // The first message is saved, but the page doesn't know it yet. Enter holds the second one; Stop lets go of it.
  let release = () => {};
  const held = new Promise<void>((resolve) => { release = resolve; });
  let saved = () => {};
  const first = new Promise<void>((resolve) => { saved = resolve; });
  await page.route("**/comments", async (route) => {
    if (route.request().method() !== "POST") return route.continue();
    const response = await route.fetch();
    saved();
    await held;
    await route.fulfill({ response });
  });
  await write(page, "Count the coins, too.");
  await first;
  await field(page).fill("And the notes.");
  await field(page).press("Enter");
  const stopped = page.waitForResponse((response) => response.request().method() === "POST" && /cancel|stop|interrupt/.test(response.url()), SLOW);
  await page.getByRole("button", { name: "Stop", exact: true }).click();
  expect((await stopped).ok()).toBe(true);
  release();
  await expect(talk(page).getByText(/^Stopped after/).first()).toBeVisible(SLOW);
  await expect(field(page)).toContainText("And the notes.");
  const comments = JSON.stringify(await owner.ok("GET", `/api/issues/${task.id}/comments`));
  expect(comments).toContain("Count the coins, too.");
  expect(comments).not.toContain("And the notes.");
  await picture(page, "kept");
});
