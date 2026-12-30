import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { expect, test } from "@playwright/test";
import { json, send } from "./agent-chat.shared";

test.setTimeout(240_000);
// Needs real runnerd and this flow's own scripted Codex:
// --config tests/e2e/playwright-answer-read-at-stop.config.ts with PAPERCLIP_RUNNER_BINARY. CI: scripts/native-e2e.mjs.
const dir = process.env.PAPERCLIP_ANSWER_AT_STOP_DIR;
test.skip(!dir, "Runs with tests/e2e/playwright-answer-read-at-stop.config.ts.");

type Entry = { kind: "opening" | "accepted" | "read"; text: string };
let file = "";
const session = () => existsSync(file)
  ? readFileSync(file, "utf8").split("\n").filter(Boolean).map(line => JSON.parse(line) as Entry) : [];
const count = (kind: Entry["kind"]) => session().filter(entry => entry.kind === kind).length;
/** The texts that gave the agent the answer as new input. The settled card in an opening's task history is not new input. */
const givenAsNew = () => session().filter(({ kind, text }) => kind === "read" ? text.startsWith("Answered: One club")
  : kind === "opening" && /Answered questions(?:\\+n|\n){2}(?:(?!\\+n\\+n|\n\n)[\s\S]){0,400}Garden club/.test(text)).map(entry => entry.kind);

// A person answers a card while a later turn of the agent works, and presses Stop just before the agent reads the answer. The agent
// reads it all the same, and its report of that read comes after the Stop. The person's next message must not bring the answer again.
test("an answer the agent reads just as a person presses Stop reaches it once", async ({ page, request }) => {
  file = join(dir!, `session-${Date.now()}.jsonl`);
  writeFileSync(join(dir!, "current"), file);
  const original = await json(await request.get("/api/instance/settings/experimental"));
  await json(await request.patch("/api/instance/settings/experimental", { data: { enableNativeRunner: true, enableClassicTaskInterface: false } }));
  let taskId = "";
  const runs = async () => taskId ? await json(await request.get(`/api/issues/${taskId}/runs`)) as any[] : [];
  const live = async () => (await runs()).filter(run => ["queued", "running"].includes(run.status)).length;
  try {
    const company = await json(await request.post("/api/companies", { data: { name: `Answer at Stop ${Date.now()}` } }));
    const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
      name: "Alpha", role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    } }));
    const task = await json(await request.post(`/api/companies/${company.id}/issues`, { data: {
      title: "Write a letter", description: "Write one letter to a club.", status: "todo", assigneeAgentId: agent.id,
    } }));
    taskId = task.id;
    const shot = (name: string) => page.screenshot({ path: test.info().outputPath(`${name}.png`) });

    await page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
    const choice = page.getByRole("radio", { name: "Garden club", exact: true }).last();
    await expect(choice).toBeVisible({ timeout: 90_000 });
    await expect.poll(live, { timeout: 60_000 }).toBe(0);
    await shot("1-the-agent-asks");

    // Work goes on beside the open question. The card holds this page's input box, so this message comes from outside the page.
    await json(await request.post(`/api/issues/${task.id}/comments`, { data: { body: "Please start with the date." } }));
    await expect.poll(() => count("opening"), { timeout: 90_000 }).toBe(2);
    await expect(page.getByText("Writing the letter now.").first()).toBeVisible({ timeout: 60_000 });

    await page.getByRole("button", { name: /^Answer question: Which club/ }).click();
    await choice.click();
    await page.getByRole("button", { name: "Submit answers", exact: true }).last().click();
    await expect.poll(() => count("accepted"), { timeout: 60_000 }).toBe(1);
    expect(givenAsNew()).toEqual([]);
    await shot("2-answered-while-it-works");

    const [stopped] = (await runs()).filter(run => run.status === "running");
    await page.getByRole("button", { name: "Stop", exact: true }).first().click();
    await expect.poll(givenAsNew, { timeout: 30_000 }).toEqual(["read"]);
    // The turn's end follows the report of the read, so the server has had both.
    await expect.poll(async () => (await json(await request.get(`/api/heartbeat-runs/${stopped.runId}/events?limit=1000`)) as any[])
      .some(event => ["turn.interrupted", "turn.cancelled"].includes(event.eventType)), { timeout: 60_000 }).toBe(true);
    await expect.poll(live, { timeout: 60_000 }).toBe(0);
    await shot("3-stopped");

    await send(page, "Now add a greeting.");
    await expect.poll(() => count("opening"), { timeout: 90_000 }).toBe(3);
    expect(session().findLast(entry => entry.kind === "opening")!.text).toContain("Now add a greeting.");
    expect(givenAsNew()).toEqual(["read"]);
    await expect(page.getByText("Now add a greeting.", { exact: true }).first()).toBeVisible();
    await shot("4-the-next-message");
  } finally {
    for (const run of (await runs()).filter(run => ["queued", "running"].includes(run.status)))
      await request.post(`/api/heartbeat-runs/${run.runId}/cancel`, { data: {} });
    await request.patch("/api/instance/settings/experimental", { data: {
      enableNativeRunner: original.enableNativeRunner, enableClassicTaskInterface: original.enableClassicTaskInterface } });
  }
});
