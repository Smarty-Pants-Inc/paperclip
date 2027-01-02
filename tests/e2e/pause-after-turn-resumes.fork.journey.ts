import { expect, test } from "@playwright/test";
import { json } from "./agent-chat.shared";

test.use({ trace: "retain-on-failure" });
test.setTimeout(180_000);
// Needs real runnerd and the deterministic Codex provider:
// --config tests/e2e/playwright-runner-native.config.ts with PAPERCLIP_STOP_FAKE_CODEX and PAPERCLIP_RUNNER_BINARY.
test.skip(!process.env.PAPERCLIP_STOP_FAKE_CODEX, "Set PAPERCLIP_STOP_FAKE_CODEX and PAPERCLIP_RUNNER_BINARY for real runnerd.");

// An agent's turn is over, and its Runner on the server's machine waits for a next turn. A person pauses the agent, resumes
// it and writes on the same task. The red: the page shows "Pausing agent" and Resume stays disabled until the Runner's
// idle time is over, which can take half an hour.
test("an agent paused just after its turn can be resumed and works on", async ({ page, request }) => {
  const original = await json(await request.get("/api/instance/settings/experimental"));
  const setNativeRunner = async (enableNativeRunner: boolean) => json(await request.fetch("/api/instance/settings/experimental",
    { method: "PATCH", data: { enableNativeRunner } }));
  await setNativeRunner(true);
  try {
    const company = await json(await request.post("/api/companies", { data: { name: `Pause after a turn ${Date.now()}` } }));
    const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
      name: "Alpha", role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    } }));
    const task = await json(await request.post(`/api/companies/${company.id}/issues`, { data: {
      title: "First work", description: "Please do the first work.", status: "todo", assigneeAgentId: agent.id,
    } }));
    const finished = async () => (await json(await request.get(`/api/companies/${company.id}/heartbeat-runs?limit=100`)) as any[])
      .filter(run => run.agentId === agent.id && run.status === "succeeded").length;
    await expect.poll(finished, { timeout: 90_000, intervals: [500] }).toBe(1);

    await page.goto(`/${company.issuePrefix}/agents/${agent.id}`);
    const choose = async (action: "Pause" | "Resume") => {
      await page.getByRole("button", { name: "Open actions for Alpha" }).click();
      // Playwright waits until the action is enabled: it isn't while the agent is still pausing or resuming.
      await page.getByRole("button", { name: action, exact: true }).click({ timeout: 20_000 });
    };
    await choose("Pause");
    await choose("Resume");

    await json(await request.post(`/api/issues/${task.id}/comments`, { data: { body: "Please go on." } }));
    await expect.poll(finished, { timeout: 60_000, intervals: [500] }).toBe(2);
  } finally {
    await setNativeRunner(original.enableNativeRunner);
  }
});
