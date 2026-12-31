import fs from "node:fs";
import path from "node:path";
import { expect, test, type APIRequestContext } from "@playwright/test";
import { json } from "./agent-chat.shared";

const out = process.env.CQ_OUT!;
const post = async (r: APIRequestContext, url: string, data: unknown) => json(await r.post(url, { data }));
const get = async (r: APIRequestContext, url: string) => json(await r.get(url));

for (const kind of ["CARD", "APPROVAL", "NONE", "SAME", "OWN", "CHAT", "RACE", "BUSY"]) {
  test(`closing reply: ${kind}`, async ({ request, page }) => {
    await json(await request.patch("/api/instance/settings/experimental", {
      data: { enableNativeRunner: true, enableAgentChat: true, enableClassicTaskInterface: false },
    }));
    const tag = `${kind}-${Date.now()}`;
    const company = await post(request, "/api/companies", { name: `Reports ${tag}` });
    const root = `/api/companies/${company.id}`;
    const agent = await post(request, `${root}/agents`, {
      name: "Report writer", role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    });
    const priorCard = ["CARD", "SAME", "RACE"].includes(kind);
    const chat = kind === "CHAT";
    const approval = kind === "APPROVAL" || chat;
    const issue = chat ? await post(request, `${root}/chats/${agent.id}`, {}) :
      await post(request, `${root}/issues`, {
        title: "Prepare a report", status: "todo", description: `SETUP-${priorCard ? "CARD" : kind}`,
        ...(!approval && { assigneeAgentId: agent.id }),
      });
    const url = `/api/issues/${issue.id}`;
    const cards = () => get(request, `${url}/interactions`);
    const approvals = () => get(request, `${url}/approvals`);
    const runs = async (): Promise<{ id: string; status: string }[]> => {
      const rows = await get(request, `${root}/heartbeat-runs?agentId=${agent.id}`);
      return (rows.items ?? rows).slice().reverse();
    };
    const ended = async (count: number) => {
      await expect.poll(async () => {
        const current = await runs();
        const failed = current.find(run => run.status === "failed");
        if (failed) {
          const detail = await get(request, `/api/heartbeat-runs/${failed.id}`);
          throw new Error(`Run ${failed.id}: ${detail.errorCode}`);
        }
        return current.map(run => run.status);
      }, { timeout: 60_000 }).toEqual(Array(count).fill("succeeded"));
    };
    if (approval) {
      await post(request, `${root}/approvals`, {
        type: "request_board_approval", requestedByAgentId: agent.id, issueIds: [issue.id],
        payload: { title: "Buy the data set", summary: "The report needs it." },
      });
      if (!chat) await json(await request.patch(url, { data: { assigneeAgentId: agent.id } }));
    }
    if (!chat) await ended(1);
    const before = await runs();
    const [card] = await cards();
    if (priorCard) expect(card?.status).toBe("pending");
    if (approval) expect((await approvals())[0]?.status).toBe("pending");
    const answers = [{ questionId: "title", optionIds: ["short"] }];
    const answerCard = (id: string) => post(request, `${url}/interactions/${id}/respond`, { answers });

    await post(request, `${url}/comments`, { body: `Is it ready? FOLLOWUP-${tag}`, clientRequestId: crypto.randomUUID() });
    if (kind === "RACE" || kind === "BUSY") {
      await expect.poll(() => fs.existsSync(path.join(out, tag + ".ready")), { timeout: 45_000 }).toBe(true);
      try {
        expect((await runs()).at(-1)?.status).toBe("running");
        if (kind === "RACE") await answerCard(card.id);
        else await post(request, `${url}/comments`, { body: "Please add a chart. ADD-CHART" });
      } finally {
        fs.writeFileSync(path.join(out, tag + ".resume"), "");
      }
    }
    await ended(before.length + (kind === "RACE" || kind === "BUSY" ? 2 : 1));
    const all = await runs();
    const run = await get(request, `/api/heartbeat-runs/${all[before.length]!.id}`);
    const comments = await get(request, `${url}/comments?order=asc`);
    const replies = comments.filter((row: { createdByRunId: string }) => row.createdByRunId === run.id)
      .map((row: { body: string }) => row.body);
    const [after] = await cards();
    console.log(JSON.stringify({ kind, reason: run.resultJson.finalizationReasonCode, summary: run.resultJson.nativeResult?.summary, replies,
      runs: all.length, card: after?.status, approval: (await approvals())[0]?.status }));
    if (approval) expect((await approvals())[0]?.status).toBe("pending");
    if (priorCard || kind === "OWN") {
      expect(after).toMatchObject({ status: kind === "RACE" ? "answered" : "pending",
        ...(priorCard ? { id: card.id } : { sourceRunId: run.id }) });
    }
    if (kind === "RACE") expect(after.result.answers).toEqual(answers);
    const answer = `Report ready: ${tag}.`;
    const question = `PDF or spreadsheet? (${tag})`;
    const expected = kind === "SAME" || kind === "OWN" ? answer : answer + "\n\n" + question;
    expect(replies).toEqual([expected]);

    // Check the persisted reply in both layouts, not a transient streaming item.
    const route = chat ? `chats/${agent.id}` : `issues/${issue.identifier}`;
    await page.goto(`/${company.issuePrefix}/${route}`);
    for (const width of [1280, 390]) {
      await page.setViewportSize({ width, height: 850 });
      await expect(page.getByText(answer, { exact: true }).first()).toBeVisible();
      if (expected !== answer) await expect(page.getByText(question, { exact: true }).first()).toBeVisible();
    }
    if (kind === "CARD" || kind === "OWN") {
      await answerCard(after.id);
      await ended(before.length + 2);
      expect((await cards())[0]).toMatchObject({ id: after.id, status: "answered", result: { answers } });
    }
  });
}
