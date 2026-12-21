import { expect, test } from "@playwright/test";
import { json, send } from "./agent-chat.shared";

test.use({ trace: "retain-on-failure" });
test.setTimeout(240_000);
// Needs real runnerd and the deterministic Codex provider:
// --config tests/e2e/playwright-runner-native.config.ts with PAPERCLIP_STOP_FAKE_CODEX and PAPERCLIP_RUNNER_BINARY.
test.skip(!process.env.PAPERCLIP_STOP_FAKE_CODEX, "Set PAPERCLIP_STOP_FAKE_CODEX and PAPERCLIP_RUNNER_BINARY for real runnerd.");

const STARTED = "This reply started a new conversation: the agent does not have the earlier one in front of it.";
const KEPT = "Your earlier messages are still here.";

// A person's chat with an agent starts a new conversation twice. The first time the server names no reason (the agent's
// instructions were edited); the second time it names one (the person picked the task's workspace). Each "New session" divider in the
// chat shows what its notice holds: the reason when the notice has one, and only the usual sentence when it has none.
test("the chat's New session divider shows the reason its notice holds", async ({ page, request }) => {
  const original = await json(await request.get("/api/instance/settings/experimental"));
  await json(await request.patch("/api/instance/settings/experimental", {
    data: { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true },
  }));
  const company = await json(await request.post("/api/companies", { data: { name: `New session reason ${Date.now()}` } }));
  try {
    const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
      name: "Alpha", role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    } }));
    await page.goto(`/${company.issuePrefix}/chats/${agent.id}`);
    let chat: any;
    const comments = async () => {
      chat = await json(await request.get(`/api/companies/${company.id}/chats/${agent.id}`));
      return chat ? await json(await request.get(`/api/issues/${chat.id}/comments?order=asc`)) as any[] : [];
    };
    const ask = async (text: string, replies: number) => {
      await send(page, text);
      await expect.poll(async () => (await comments()).filter(comment => comment.authorAgentId === agent.id).length,
        { timeout: 120_000, intervals: [1_000] }).toBe(replies);
    };
    const notices = async () => (await comments()).filter(comment => comment.presentation?.kind === "system_notice"
      && comment.authorType === "system" && comment.conversationSessionGeneration != null);
    const reasonRows = (notice: any) => (notice.metadata?.sections ?? []).flatMap((section: any) => section.rows)
      .filter((row: any) => row.type === "key_value" && row.label === "Reason").map((row: any) => row.value);

    await ask("First question.", 1);
    // The agent's instructions are edited: the next reply starts a new conversation, and the server names no reason for it.
    const entry = await json(await request.get(`/api/agents/${agent.id}/instructions-bundle/file?path=AGENTS.md`));
    await json(await request.put(`/api/agents/${agent.id}/instructions-bundle/file`, { data: {
      path: "AGENTS.md", content: "You check numbers carefully.\n", baseRevisionId: entry.revision.id,
    } }));
    await ask("Second question.", 2);
    await expect.poll(async () => (await notices()).length, { timeout: 30_000 }).toBe(1);
    expect(reasonRows((await notices())[0])).toEqual([]);

    // The person picks the task's own folder as its workspace: the next reply starts a new conversation for that reason.
    const workspace = await json(await request.get(`/api/issues/${chat.id}/workspace`));
    await json(await request.put(`/api/issues/${chat.id}/workspace`, { data: {
      selection: { kind: "task_directory" }, expectedBindingRevision: workspace.bindingRevision,
      requestKey: `journey-${Date.now()}`,
    } }));
    await ask("Third question.", 3);
    await expect.poll(async () => (await notices()).length, { timeout: 30_000 }).toBe(2);
    expect(reasonRows((await notices())[1])).toEqual(["the task workspace selection changed"]);

    // What the person reads: one divider per notice, in order, each with what its notice holds.
    await page.reload();
    const dividers = page.getByText(STARTED, { exact: false });
    await expect(dividers).toHaveCount(2, { timeout: 30_000 });
    await expect(dividers.nth(0)).toHaveText(`· ${STARTED} ${KEPT}`);
    await expect(dividers.nth(1)).toHaveText(`· ${STARTED} Reason: the task workspace selection changed. ${KEPT}`);
  } finally {
    await request.patch("/api/instance/settings/experimental", {
      data: { enableAgentChat: original.enableAgentChat, enableClassicTaskInterface: original.enableClassicTaskInterface,
        enableNativeRunner: original.enableNativeRunner },
    });
  }
});
