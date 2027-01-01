import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type Page } from "@playwright/test";
import { json } from "./agent-chat.shared";

// pnpm exec playwright test --config tests/e2e/playwright-steer-placement.config.ts chat-growing-answer
//
// A person has a long chat open and the agent writes a long answer. Each new piece changes one paragraph. The browser must not
// style the whole page again for it, and React must not draw the saved messages again: on a phone that work is heat.
// The case counts work and measures no time, because the same page takes a different time on each machine and in each run.
//
// For each piece React draws 850 to 1,000 components when every saved message is drawn again, and 200 to 240 when they are left
// alone. The browser restyles more than 1,000 elements when a rule looks at the whole thread, and 50 to 90 when none does.
const DRAWN_PER_PIECE = 300;
const RESTYLED_PER_PIECE = 600;
const root = process.env.PAPERCLIP_PLACEMENT_DIR!;
const SAVED = 60;
const saved = (n: number) => `Answer ${n}\n\n` + Array.from({ length: 4 }, (_, i) => `### Finding ${i + 1}\n\nThe agent looked at the shop, checked **the edge cases**, and wrote down the result.\n\n- Keep what works.\n- Check the next change.\n\n\`\`\`ts\nconst result = await check();\n\`\`\``).join("\n\n");

async function openLongChat(page: Page) {
  const { request } = page;
  await json(await request.patch("/api/instance/settings/experimental", { data: { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true } }));
  const dir = test.info().outputPath("provider");
  fs.mkdirSync(dir, { recursive: true });
  fs.writeFileSync(path.join(root, "current"), dir);
  fs.writeFileSync(path.join(dir, "grow"), "");
  const company = await json(await request.post("/api/companies", { data: { name: `Growing answer ${Date.now()}` } }));
  const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
    name: "Planner", role: "engineer", adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
  } }));
  const chat = await json(await request.post(`/api/companies/${company.id}/chats/${agent.id}`, { data: {} }));
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
  try {
    for (let n = 0; n < SAVED; n += 1) {
      const at = new Date(Date.now() - (SAVED - n) * 60_000), person = n % 4 === 0, runId = person ? null : randomUUID();
      if (runId) await sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, native_issue_id, runtime_mode, status, created_at, started_at, finished_at, updated_at, context_snapshot)
        values (${runId}, ${company.id}, ${agent.id}, ${chat.id}, ${chat.id}, 'native', 'succeeded', ${at}, ${at}, ${at}, ${at},
          ${sql.json({ issueId: chat.id, conversationSessionGeneration: chat.conversationSessionGeneration })})`;
      await sql`insert into issue_comments (company_id, issue_id, author_type, author_user_id, author_agent_id, created_by_run_id, body, created_at, updated_at)
        values (${company.id}, ${chat.id}, ${person ? "user" : "agent"}, ${person ? chat.conversationUserId : null}, ${person ? null : agent.id}, ${runId},
          ${person ? `Question ${n}: would it break anything?` : saved(n)}, ${at}, ${at})`;
    }
  } finally { await sql.end(); }
  // Counts the components React draws, as its own developer tools do: a fiber that is new in a commit and did work in it.
  await page.addInitScript(() => {
    type Fiber = { alternate: Fiber | null; child: Fiber | null; sibling: Fiber | null; tag: number; flags: number };
    const seen = (window as any).__work = { drawn: 0, commits: 0 };
    const walk = (now: Fiber, before: Fiber | null) => {
      if (now === before) return;
      if ([0, 1, 11, 14, 15].includes(now.tag) && now.flags & 1) seen.drawn += 1;
      if (now.child !== before?.child) for (let child = now.child; child; child = child.sibling) walk(child, child.alternate);
    };
    (window as any).__REACT_DEVTOOLS_GLOBAL_HOOK__ = { renderers: new Map(), supportsFiber: true, inject: () => 1, onCommitFiberUnmount() {}, onPostCommitFiberRoot() {},
      onCommitFiberRoot(_: number, tree: { current: Fiber }) { seen.commits += 1; walk(tree.current, tree.current.alternate); } };
  });
  await page.goto(`/${company.issuePrefix}/chats/${agent.id}`);
  await expect(page.getByText(`Answer ${SAVED - 1}`, { exact: true })).toBeVisible({ timeout: 30_000 });
  const stop = async () => {
    for (const run of await json(await request.get(`/api/issues/${chat.id}/live-runs`))) await request.post(`/api/heartbeat-runs/${run.id}/cancel`, { data: {} });
  };
  return { dir, stop };
}

/** The highest wordN on the page: how far the answer has grown. */
const grown = (page: Page) => page.evaluate(() => Math.max(0, ...(document.querySelector('[data-testid="task-chat-scroller"]')?.textContent?.match(/word(\d+) /g) ?? []).map(word => Number(word.slice(4)))));

for (const [size, use] of [["phone", { viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true }], ["desktop", { viewport: { width: 1440, height: 900 } }]] as const) {
  test.describe(size, () => {
    test.use(use);
    test(`a growing answer in a long chat leaves the saved messages alone (${size})`, async ({ page }, info) => {
      const chat = await openLongChat(page);
      try {
        await expect.poll(() => fs.existsSync(path.join(chat.dir, "verified")), { timeout: 60_000 }).toBe(true);
        const editor = page.getByRole("textbox", { name: "editable markdown" }).last();
        await editor.fill("Please write it all down.");
        await editor.press("Enter");
        await expect.poll(() => grown(page), { timeout: 90_000 }).toBeGreaterThan(20);

        const trace = await page.context().browser()!.newBrowserCDPSession();
        let restyled = 0;
        trace.on("Tracing.dataCollected", ({ value }) => { for (const event of value as any[]) if (event.name === "UpdateLayoutTree") restyled += Number(event.args?.elementCount ?? 0); });
        const [from, workBefore] = [await grown(page), await page.evaluate(() => ({ ...(window as any).__work }))];
        await trace.send("Tracing.start", { transferMode: "ReportEvents", traceConfig: { includedCategories: ["devtools.timeline", "blink"] } } as never);
        await expect.poll(() => grown(page), { timeout: 60_000, intervals: [1_000] }).toBeGreaterThan(from + 80);
        const done = new Promise(resolve => trace.once("Tracing.tracingComplete", resolve));
        await trace.send("Tracing.end");
        await done;
        const [to, work] = [await grown(page), await page.evaluate(() => ({ ...(window as any).__work, elements: document.querySelectorAll("*").length }))];
        const pieces = to - from;
        const count = { size, pieces, elements: work.elements, restyledPerPiece: Math.round(restyled / pieces), drawnPerPiece: Math.round((work.drawn - workBefore.drawn) / pieces), commitsPerPiece: +((work.commits - workBefore.commits) / pieces).toFixed(1) };
        console.log("Work for each new piece:", JSON.stringify(count));
        await page.screenshot({ path: info.outputPath("growing.png") });
        expect(count.drawnPerPiece, "components drawn for each new piece of the answer").toBeGreaterThan(0);
        expect(count.drawnPerPiece, "components drawn for each new piece of the answer").toBeLessThan(DRAWN_PER_PIECE);
        expect(count.restyledPerPiece, "elements restyled for each new piece of the answer").toBeGreaterThan(0);
        expect(count.restyledPerPiece, "elements restyled for each new piece of the answer").toBeLessThan(RESTYLED_PER_PIECE);
      } finally {
        await chat.stop();
      }
    });
  });
}
