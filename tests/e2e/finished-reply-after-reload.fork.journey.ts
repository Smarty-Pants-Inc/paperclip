import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { expect, test } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// Ours. A finished reply is drawn from a short record of its work after a reload, and from the whole run once a person
// opens that work. Both have to say the same: the same groups under the same names, and the agent's notes as words.
test.setTimeout(300_000);

type Step = { call: string; app?: string } | { note: string };
const REPLIES: { asks: string; status: "failed" | "succeeded"; steps: Step[]; answer: string; groups: string[]; notes: string[] }[] = [
  { asks: "File the harvest in the tracker.", status: "failed", answer: "The run failed before it completed.",
    steps: [{ call: "create_issue", app: "linear" }], groups: ["Used connected tools"], notes: [] },
  { asks: "File the harvest and read the list.", status: "failed", answer: "The run failed after the list.",
    steps: [{ call: "create_issue", app: "linear" }, { call: "cat list.csv" }], groups: ["Used connected tools, ran commands"], notes: [] },
  { asks: "Look at the list, then stop.", status: "failed", answer: "The run failed after two notes.",
    steps: [{ note: "I look at the list first." }, { note: "The list is long." }], groups: [], notes: ["I look at the list first.", "The list is long."] },
  { asks: "Compare the four months.", status: "succeeded", answer: "All four months are read.",
    steps: [{ call: "cat january.csv" }, { call: "cat february.csv" }, { note: "Two are read. Now the rest." }, { call: "cat march.csv" }, { call: "cat april.csv" }],
    groups: ["Ran two commands", "Ran two commands"], notes: [] },
];

const SIZES = [{ name: "desktop", width: 1440, height: 900 }, { name: "phone", width: 390, height: 844 }];

for (const { name: size, ...viewport } of SIZES) {
  test(`a finished reply says the same after a reload, through its link and once its work is opened (${size})`, async ({ page, request }, info) => {
    await page.setViewportSize(viewport);
    const f = await setup(request);
    const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
    const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
    try {
      for (const [index, reply] of REPLIES.entries()) {
        // Each reply gets a chat of its own: an agent made for it, with one finished run.
        const agent = await json(await request.post(`/api/companies/${f.company.id}/agents`, {
          data: { name: `Helper ${index + 1}`, adapterType: "process", adapterConfig: { command: process.execPath, args: ["--version"] },
            runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } },
        }));
        const chat = await json(await request.post(`/api/companies/${f.company.id}/chats/${agent.id}`, { data: {} }));
        await sql`update agents set adapter_type = 'paperclip_runner' where id = ${agent.id}`;
        const runId = randomUUID(), questionId = randomUUID(), answerId = randomUUID(), start = Date.now() - 3_600_000;
        const at = (seconds: number) => new Date(start + seconds * 1000);
        await sql`insert into issue_comments (id, company_id, issue_id, author_type, author_user_id, body, created_at, updated_at)
          values (${questionId}, ${f.company.id}, ${chat.id}, 'user', ${chat.conversationUserId}, ${reply.asks}, ${at(0)}, ${at(0)})`;
        await sql`insert into heartbeat_runs (id, company_id, agent_id, issue_id, native_issue_id, runtime_mode, status, error, created_at, started_at, finished_at, updated_at, context_snapshot)
          values (${runId}, ${f.company.id}, ${agent.id}, ${chat.id}, ${chat.id}, 'native', ${reply.status}, ${reply.status === "failed" ? reply.answer : null},
            ${at(1)}, ${at(1)}, ${at(40)}, ${at(40)},
            ${sql.json({ issueId: chat.id, conversationSessionGeneration: chat.conversationSessionGeneration, wakeCommentId: questionId })})`;
        let seq = 0;
        const event = (eventType: string, itemId: string, payload: object) => {
          const when = at(2 + seq);
          return sql`insert into heartbeat_run_events (company_id, agent_id, run_id, seq, event_type, created_at, payload)
            values (${f.company.id}, ${agent.id}, ${runId}, ${++seq}, ${eventType}, ${when}, ${sql.json({ prpEvent: {
              schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType, runId, emittedAt: when.toISOString(), itemId, payload } })})`;
        };
        for (const [position, step] of reply.steps.entries()) {
          const id = `step-${position}`;
          if ("note" in step) {
            await event("item.completed", id, { kind: "agentMessage", channel: "progress", text: step.note });
            continue;
          }
          const execution = { schema: "paperclip.tool.execution.v1", executionId: id, name: step.call, namespace: step.app ?? null,
            transport: step.app ? "mcp" : "process", operation: step.app ? "unknown" : "execute" };
          await event("tool.execution.started", id, { ...execution, status: "running" });
          await event("tool.execution.completed", id, { ...execution, status: "completed" });
        }
        await sql`insert into issue_comments (id, company_id, issue_id, author_type, author_agent_id, created_by_run_id, body, created_at, updated_at)
          values (${answerId}, ${f.company.id}, ${chat.id}, 'agent', ${agent.id}, ${runId}, ${reply.answer}, ${at(41)}, ${at(41)})`;

        const route = `/${f.company.issuePrefix}/chats/${agent.id}`;
        const thread = page.getByTestId("task-chat-scroller");
        const groups = thread.locator('[data-work-disclosure] button[aria-expanded], [data-testid="task-chat-activity-phase-toggle"]');
        const says = async (when: string) => {
          await expect(thread.getByText(reply.answer, { exact: true }), when).toBeVisible({ timeout: 45_000 });
          await expect.poll(async () => (await groups.allInnerTexts()).map(firstLine), { message: `${reply.asks} ${when}`, timeout: 20_000 }).toEqual(reply.groups);
          for (const note of reply.notes) await expect(thread.getByText(note, { exact: true }), when).toBeVisible();
        };
        const picture = (when: string) => page.screenshot({ path: info.outputPath(`${index + 1}-${when}.png`) });

        await page.goto(route);
        await says("opened");
        await page.reload();
        await says("after a reload");
        await picture("reload");
        await page.goto(`${route}#comment-${answerId}`);
        await says("through its link");
        if (reply.status === "failed" && reply.groups.length) {
          await groups.first().click();
          await expect(thread.getByTestId("task-chat-runner-activity-list").first(), "one click shows the work").toBeVisible({ timeout: 20_000 });
          await says("with its work opened");
          await picture("opened");
        }
      }
    } finally {
      await sql.end();
      await f.restore();
    }
  });
}

const firstLine = (text: string) => text.trim().split("\n")[0]!.trim();
