import { randomUUID } from "node:crypto";
import { existsSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { json, send } from "./agent-chat.shared";

// A turn falls and the server tries again by itself: the person sees no error, only the usual status line saying
// "Retrying: " and why. When the last try has fallen too, there is one plain failure with a Retry that works.
// Needs real runnerd and the stand-in model: --config tests/e2e/playwright-falling-turn.config.ts
test.skip(!process.env.PAPERCLIP_FALLING_TURN, "Run with tests/e2e/playwright-falling-turn.config.ts and real runnerd.");
test.use({ trace: "retain-on-failure" });

const FILLER = /run failed before it completed/i;
const ANSWER = "The plan is ready: buy the paint on Monday.";
const PARTIAL = "First, measure the wall from the floor to the ceiling.";
const DESKTOP = { width: 1280, height: 900 };
const PHONE = { width: 390, height: 844 };
const state = () => path.dirname(process.env.PAPERCLIP_STOP_CODEX_LOG!);
const flag = (name: string, model: string) => path.join(state(), `${name}-${model}`);
// How often the model was asked to go on. A resumed conversation is not sent its message again.
const turnsOf = (model: string) => {
  const file = path.join(state(), "turns.jsonl");
  return existsSync(file) ? readFileSync(file, "utf8").trim().split("\n")
    .filter((line) => (JSON.parse(line) as { model: string }).model === model).length : 0;
};

/** Everything the page ever showed of an error, also between two looks and across reloads. */
async function watchForErrors(page: Page) {
  await page.addInitScript(() => {
    const note = () => {
      const main = document.querySelector("main")?.innerText ?? "";
      const found: string[] = JSON.parse(sessionStorage.getItem("journey-errors") ?? "[]");
      const now = [
        /Couldn't finish/.test(main) && "Couldn't finish",
        /run failed before it completed/.test(main) && "the Runner's sentence",
        /Provider error/.test(main) && "the provider's error row",
        // A next try with a known time keeps its own notice, which says when.
        /paused after a problem/.test(main) && !/Trying again at/.test(main) && "a failure notice",
        [...document.querySelectorAll("button")].some((button) =>
          button.checkVisibility() && /^(retry|try again)/i.test(button.innerText)) && "a Retry button",
      ].filter((item): item is string => !!item && !found.includes(item));
      if (now.length) sessionStorage.setItem("journey-errors", JSON.stringify([...found, ...now]));
    };
    new MutationObserver(note).observe(document, { subtree: true, childList: true, characterData: true });
  });
}
const errorsShown = (page: Page) => page.evaluate(() => JSON.parse(sessionStorage.getItem("journey-errors") ?? "[]") as string[]);

async function shoot(page: Page, name: string) {
  for (const [size, viewport] of [["phone", PHONE], ["desktop", DESKTOP]] as const) {
    await page.setViewportSize(viewport);
    await page.screenshot({ path: test.info().outputPath(`${name}-${size}.png`) });
  }
}

type Behaviour = "once" | "busy" | "always" | "half";
/** "task" is started by the task itself, with no message; "task-message" by a person's message. */
type Where = "chat" | "task" | "task-message";

async function start(request: APIRequestContext, page: Page, behaviour: Behaviour, where: Where) {
  await json(await request.patch("/api/instance/settings/experimental", {
    data: { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true },
  }));
  const company = await json(await request.post("/api/companies", { data: { name: `Paint Works ${randomUUID().slice(0, 8)}` } }));
  const model = `stand-in-${behaviour}-${randomUUID().slice(0, 8)}${where === "chat" ? "" : "-task"}`;
  const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
    name: "Alex Painter", role: "engineer", adapterType: "paperclip_runner",
    adapterConfig: { provider: "codex", model },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
  } }));
  writeFileSync(flag("hold", model), "");
  await page.setViewportSize(DESKTOP);
  await page.route("**/api/announcements/current", (route) => route.fulfill({ json: null }));
  await watchForErrors(page);
  // On a slow connection the read that holds only the fallen run is drawn well before the one that holds its next try.
  if (behaviour === "busy") await page.route(/\/runs\?view=recent/, async (route) => {
    await new Promise((resolve) => setTimeout(resolve, 2_000));
    await route.continue().catch(() => {});
  });

  let issue: { id: string; identifier?: string };
  const runs = async () => (await json(await request.get(`/api/companies/${company.id}/heartbeat-runs?limit=100`)) as any[])
    .filter((run) => run.agentId === agent.id && run.contextSnapshot?.issueId === issue.id)
    .sort((a, b) => a.createdAt.localeCompare(b.createdAt));
  if (where === "chat") {
    await page.goto(`/${company.issuePrefix}/chats/${agent.id}`);
    await send(page, "Please plan the painting. WORD-FALL");
    const chat = async () => json(await request.get(`/api/companies/${company.id}/chats/${agent.id}`));
    await expect.poll(async () => (await chat())?.id ?? null).not.toBeNull();
    issue = await chat();
  } else {
    issue = await json(await request.post(`/api/companies/${company.id}/issues`, { data: {
      title: "Plan the painting", status: "todo", assigneeAgentId: agent.id,
      description: where === "task" ? "Plan the painting of the hall. WORD-FALL" : "Plan the painting of the hall.",
    } }));
    await page.goto(`/${company.issuePrefix}/issues/${issue.identifier}`);
    if (where === "task-message") {
      // The task's own first run answers; the person's message then starts the turn that falls.
      await expect.poll(async () => (await runs()).map((run) => run.status), { timeout: 120_000 }).toEqual(["succeeded"]);
      await send(page, "Please plan the ceiling too. WORD-FALL");
    }
  }
  const comments = async () => (await json(await request.get(`/api/issues/${issue.id}/comments?order=asc`)) as any[])
    .map((comment) => comment.body as string);
  const interruption = async () => (await json(await request.get(`/api/issues/${issue.id}`))).interruption ?? null;
  // Nothing runs and nothing is planned.
  const quiet = async (forSeconds: number) => {
    let since = Date.now();
    await expect.poll(async () => {
      const busy = (await runs()).some((run) => ["queued", "running", "scheduled_retry"].includes(run.status));
      if (busy || ["working", "retry_scheduled"].includes((await interruption())?.state)) since = Date.now();
      return Date.now() - since >= forSeconds * 1_000;
    }, { timeout: 300_000, intervals: [1_000] }).toBe(true);
  };
  return { company, issue: issue!, model, runs, comments, interruption, quiet, earlierRuns: where === "task-message" ? 1 : 0 };
}

const cases: Array<[Behaviour, Where]> = [
  ["once", "chat"], ["once", "task"], ["once", "task-message"],
  ["busy", "chat"], ["busy", "task"],
  ["always", "chat"], ["always", "task"],
  ["half", "chat"], ["half", "task"],
];
const titles: Record<Behaviour, string> = {
  once: "fails once, then answers", busy: "is busy until the turn falls, then answers",
  always: "fails until nothing more is planned, then Retry", half: "writes half an answer, falls, then answers",
};

for (const [behaviour, where] of cases) {
  test(`a ${where} that ${titles[behaviour]}`, async ({ page, request }) => {
    const ctx = await start(request, page, behaviour, where);
    const main = page.locator("main").first();
    const line = page.getByTestId("task-chat-status-line");
    const why = behaviour === "busy" || behaviour === "always" ? "the AI provider is busy" : "the last reply broke off";

    // What the Inbox counts and lists as failed.
    const failedInInbox = async () => ({
      badge: (await json(await request.get(`/api/companies/${ctx.company.id}/sidebar-badges`))).failedRuns as number,
      listed: (await json(await request.get(`/api/companies/${ctx.company.id}/heartbeat-runs?latestFailuresOnly=true`))).length as number,
    });
    // The turn falls and the next try waits at the model. All the way there the Inbox hears of no failure.
    let loudest = 0;
    await expect.poll(async () => {
      const seen = await failedInInbox();
      loudest = Math.max(loudest, seen.badge, seen.listed);
      return turnsOf(ctx.model);
    }, { timeout: 180_000, intervals: [500] }).toBe(ctx.earlierRuns + 2);
    expect(loudest).toBe(0);
    for (const reloaded of [false, true]) {
      if (reloaded) await page.reload();
      await expect(line).toContainText(`Retrying: ${why}`, { timeout: 60_000 });
      await expect(line).not.toContainText("Paperclip");
      if (behaviour === "half") await expect(main).toContainText(PARTIAL);
      await expect(main).not.toContainText(FILLER);
      await shoot(page, reloaded ? "2-retrying-reloaded" : "1-retrying");
      await page.setViewportSize(PHONE);
      await expect(line).toContainText(`Retrying: ${why}`);
      await page.setViewportSize(DESKTOP);
    }
    // Not once since the page opened, not even between the fall and the next try.
    expect(await errorsShown(page)).toEqual([]);
    expect((await ctx.comments()).filter((body) => FILLER.test(body))).toEqual([]);
    rmSync(flag("hold", ctx.model));

    if (behaviour === "always") {
      await expect.poll(async () => (await ctx.interruption())?.state, { timeout: 180_000 }).toBe("failed");
      // It stays so: nothing tries again by itself, the person's unanswered message included.
      await ctx.quiet(45);
      for (const reloaded of [false, true]) {
        if (reloaded) await page.reload();
        await expect(page.getByRole("button", { name: /^(retry|try again)/i })).toHaveCount(1, { timeout: 60_000 });
        await expect(main).toContainText(/capacity|overloaded/i);
        await expect(main).not.toContainText(FILLER);
        // One plain failure: the tries before the last one show nothing of their own.
        await expect(main).not.toContainText("Couldn't finish");
        await expect(main).not.toContainText("Provider error");
        await shoot(page, reloaded ? "4-failed-reloaded" : "3-failed");
      }
      // A final failure raises what it always did.
      expect(await failedInInbox()).toEqual({ badge: 1, listed: 1 });
      const before = (await ctx.runs()).length;
      expect(turnsOf(ctx.model)).toBe(before);
      writeFileSync(flag("healthy", ctx.model), "");
      await page.getByRole("button", { name: /^(retry|try again)/i }).click();
      await expect(main).toContainText(ANSWER, { timeout: 120_000 });
      await ctx.quiet(15);
      expect((await ctx.runs()).length).toBe(before + 1);
      expect(turnsOf(ctx.model)).toBe(before + 1);
      expect((await ctx.comments()).filter((body) => FILLER.test(body))).toEqual([]);
      await shoot(page, "5-after-retry");
      return;
    }

    await expect(main).toContainText(ANSWER, { timeout: 120_000 });
    await ctx.quiet(15);
    for (const reloaded of [false, true]) {
      if (reloaded) await page.reload();
      await expect(main).toContainText(ANSWER, { timeout: 60_000 });
      if (behaviour === "half") await expect(main).toContainText(PARTIAL);
      await expect(main).not.toContainText(FILLER);
      await expect(main).not.toContainText("Provider error");
      await expect(line).toHaveCount(0);
      await shoot(page, reloaded ? "4-answered-reloaded" : "3-answered");
    }
    expect(await errorsShown(page)).toEqual([]);
    expect((await ctx.runs()).slice(ctx.earlierRuns).map((run) => run.status)).toEqual(["failed", "succeeded"]);
    expect(turnsOf(ctx.model)).toBe(ctx.earlierRuns + 2);
    expect(await failedInInbox()).toEqual({ badge: 0, listed: 0 });
  });
}
