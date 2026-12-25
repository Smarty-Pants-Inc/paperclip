import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type Page } from "@playwright/test";
import { json, send } from "./agent-chat.shared";

test.use({ trace: "retain-on-failure" });
test.setTimeout(240_000);
// Needs real runnerd and the deterministic Codex provider:
// --config tests/e2e/playwright-runner-native.config.ts with PAPERCLIP_STOP_FAKE_CODEX and PAPERCLIP_RUNNER_BINARY.
test.skip(!process.env.PAPERCLIP_STOP_FAKE_CODEX, "Set PAPERCLIP_STOP_FAKE_CODEX and PAPERCLIP_RUNNER_BINARY for real runnerd.");

const HELD = 340_002;
function createSql() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  return postgres(config.database.connectionString, { max: 1 });
}

// A chat's agent answers about a finished task, and the task is opened again before the answer is saved.
test("an answer about a task that is opened again meanwhile stands in the chat once, on every page", async ({ page, request, browser }) => {
  const original = await json(await request.get("/api/instance/settings/experimental"));
  await json(await request.patch("/api/instance/settings/experimental", {
    data: { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true },
  }));
  const company = await json(await request.post("/api/companies", { data: { name: `Reopened ${Date.now()}` } }));
  const sql = createSql(), holder = createSql();
  const shots = process.env.WC_SHOTS;
  try {
    const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
      name: "Alpha", role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    } }));
    const route = `/${company.issuePrefix}/chats/${agent.id}`;
    await page.goto(route);
    await send(page, "Please have the ledgers counted.");
    let chat: any;
    const comments = async () => {
      chat = await json(await request.get(`/api/companies/${company.id}/chats/${agent.id}`));
      return chat ? await json(await request.get(`/api/issues/${chat.id}/comments?order=asc`)) as any[] : [];
    };
    const replies = async () => (await comments()).filter(comment => comment.authorAgentId === agent.id);
    await expect.poll(async () => (await replies()).length, { timeout: 120_000, intervals: [1_000] }).toBe(1);
    await expect.poll(async () => (await json(await request.get(`/api/companies/${company.id}/live-runs`))).length, { timeout: 60_000 }).toBe(0);

    const task = await json(await request.post(`/api/companies/${company.id}/issues`, { data: { title: "Count the ledgers", status: "todo" } }));
    await sql`insert into chat_task_handoffs (task_id, company_id, conversation_id, agent_id, session_generation)
      values (${task.id}::uuid, ${company.id}::uuid, ${chat.id}::uuid, ${agent.id}::uuid, ${chat.conversationSessionGeneration ?? 0})`;
    // The report's turn stands still once its answer is written and its end is not yet recorded.
    await sql.unsafe(`create or replace function holds_turn() returns trigger language plpgsql as $$ begin
      if new.event_type = 'turn.completed' then perform pg_advisory_xact_lock(${HELD}); end if; return new; end $$;
      create or replace trigger holds_turn before insert on heartbeat_run_events for each row execute function holds_turn()`);
    await holder`select pg_advisory_lock(${HELD})`;
    await json(await request.patch(`/api/issues/${task.id}`, { data: { status: "done" } }));
    await expect.poll(async () => Number((await sql`select count(*) n from pg_locks where locktype = 'advisory' and objid = ${HELD} and not granted`)[0].n),
      { timeout: 90_000 }).toBeGreaterThan(0);

    const seen: Record<string, unknown> = {};
    const look = async (name: string, on: Page) => {
      await expect(on.getByText("Please have the ledgers counted.").first()).toBeVisible({ timeout: 30_000 });
      await on.waitForTimeout(4_000);
      const finals = await on.getByTestId("task-chat-final-response").allInnerTexts();
      const notices = await on.getByTestId("task-chat-system-notice").allInnerTexts();
      seen[name] = { finals, notices, answers: (await on.locator("body").innerText()).match(/Codex completed the fake turn[^.\n]*\./g) ?? [] };
      if (shots) await on.screenshot({ path: path.join(shots, `${name}.png`), fullPage: true });
    };
    await look("a-open", page);
    await json(await request.patch(`/api/issues/${task.id}`, { data: { status: "todo" } }));
    await holder`select pg_advisory_unlock(${HELD})`;
    await expect.poll(async () => (await json(await request.get(`/api/companies/${company.id}/live-runs`))).length, { timeout: 60_000 }).toBe(0);
    await look("b-ended", page);
    await page.reload();
    await look("c-reloaded", page);
    const other = await browser.newContext({ storageState: { cookies: [], origins: [] } });
    const second = await other.newPage();
    await second.goto(new URL(route, page.url()).href);
    await look("d-second-device", second);
    await other.close();
    const phone = await browser.newContext({ viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true });
    const pocket = await phone.newPage();
    await pocket.goto(new URL(route, page.url()).href);
    await look("e-phone", pocket);
    await phone.close();
    await send(page, "And what came next?");
    const saved = async () => (await replies()).length;
    const before = await saved();
    await expect.poll(async () => await saved(), { timeout: 120_000 }).toBeGreaterThan(before);
    await expect.poll(async () => (await json(await request.get(`/api/companies/${company.id}/live-runs`))).length, { timeout: 60_000 }).toBe(0);
    await look("f-after-the-next-turn", page);
    await page.reload();
    await look("g-and-a-reload", page);
    const runs = await sql`select id, status, context_snapshot->>'wakeReason' as reason, result_json ? 'presentationDecision' as decided, created_at
      from heartbeat_runs where company_id = ${company.id}::uuid order by created_at`;
    console.log("SEEN", JSON.stringify({ seen, runs, saved: (await comments()).map(c => [c.authorType, c.body, c.createdByRunId]),
      deliveries: await sql`select status, response_comment_id from chat_completion_deliveries where company_id = ${company.id}::uuid` }, null, 1));
    // While the turn is open its answer is still the turn's own text. Afterwards it is a reply like any other, and stays one.
    for (const [name, count] of [["a-open", 1], ["b-ended", 2], ["c-reloaded", 2], ["d-second-device", 2], ["e-phone", 2],
      ["f-after-the-next-turn", 3], ["g-and-a-reload", 3]] as const) {
      const on = seen[name] as { finals: string[]; notices: string[]; answers: string[] };
      expect.soft(on.finals, name).toHaveLength(count);
      expect.soft(on.answers, `${name}: each answer once`).toHaveLength(name === "a-open" ? 2 : count);
      expect.soft(on.notices.filter(text => /has been opened again since/.test(text)), name).toHaveLength(name === "a-open" ? 0 : 1);
    }
    expect(await saved()).toBe(3);
  } finally {
    await holder`select pg_advisory_unlock_all()`.catch(() => undefined);
    await sql`drop trigger if exists holds_turn on heartbeat_run_events`.catch(() => undefined);
    await sql.end(); await holder.end();
    await request.patch("/api/instance/settings/experimental", {
      data: { enableAgentChat: original.enableAgentChat, enableClassicTaskInterface: original.enableClassicTaskInterface,
        enableNativeRunner: original.enableNativeRunner },
    });
  }
});
