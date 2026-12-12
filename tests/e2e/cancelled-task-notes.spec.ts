import { randomUUID } from "node:crypto";
import { expect, test, type APIResponse, type Response } from "@playwright/test";

async function json<T>(response: APIResponse | Response): Promise<T> {
  expect(response.ok(), `${response.status()} ${await response.text()}`).toBe(true);
  return response.json();
}

const viewports = {
  desktop: { viewport: { width: 1280, height: 840 } },
  phone: { viewport: { width: 393, height: 852 }, isMobile: true, hasTouch: true },
};

for (const [device, viewport] of Object.entries(viewports)) {
  test.describe(device, () => {
    test.use(viewport);

    for (const [terminal, startLive] of [["Cancelled", true], ["Cancelled", false], ["Done", false]] as const) {
      const scenario = startLive ? "keeps a cancelled run stopped" : terminal === "Cancelled" ? "requires the explicit reopen action" : "keeps the normal follow-up on a Done task";
      test(scenario, async ({ page, request }, testInfo) => {
        page.setDefaultTimeout(10_000);
        const terminalStatus = terminal.toLowerCase();
        const company = await json<{ id: string; issuePrefix: string }>(await request.post("/api/companies", {
          data: { name: `Closed task notes ${randomUUID()}` },
        }));
        const agent = await json<{ id: string }>(await request.post(`/api/companies/${company.id}/agents`, {
          data: {
            name: "Local process worker", role: "engineer", adapterType: "process",
            adapterConfig: {
              command: process.execPath,
              args: ["-e", "console.log('ready'); setInterval(() => {}, 1000);"],
              env: { NODE_OPTIONS: "" }, graceSec: 1,
            },
            runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
          },
        }));
        const task = await json<{ id: string; identifier: string }>(await request.post(`/api/companies/${company.id}/issues`, {
          data: { title: "Record the outcome", status: startLive ? "backlog" : terminalStatus, assigneeAgentId: agent.id },
        }));
        const taskApi = `/api/issues/${task.id}`;
        const readIssue = async () => json<{ status: string; interruption?: { intentId: string | null } }>(await request.get(taskApi));
        const status = async () => (await readIssue()).status;
        const runs = async () => (await json<Array<{
          id: string; status: string; processPid?: number; contextSnapshot?: { wakeCommentId?: string };
        }>>(await request.get(`/api/companies/${company.id}/heartbeat-runs?agentId=${agent.id}`)))
          .map(({ id, status, processPid, contextSnapshot }) => ({ id, status, processPid, wakeCommentId: contextSnapshot?.wakeCommentId }));
        const runStatuses = async () => (await runs()).map(run => ({ id: run.id, status: run.status }));
        let initialRunId: string | null = null;

        if (startLive) {
          await json(await request.patch(taskApi, { data: { status: "todo" } }));
          await expect.poll(async () => (await runs()).some(run => run.status === "running" && !!run.processPid)).toBe(true);
          initialRunId = (await runs())[0]!.id;
        }
        await page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
        if (startLive) {
          await page.getByRole("main").getByRole("button", { name: /^Change status \(current:/ }).click();
          await page.getByRole("dialog").getByRole("button", { name: /Cancelled$/ }).click();
        }
        await expect.poll(status).toBe(terminalStatus);
        const expectedRuns = initialRunId ? [{ id: initialRunId, status: "cancelled" }] : [];
        await expect.poll(runStatuses).toEqual(expectedRuns);
        const priorIntent = (await readIssue()).interruption?.intentId ?? null;
        await page.reload();

        const editor = page.getByRole("textbox", { name: "editable markdown" });
        const send = page.getByTestId("task-chat-composer-send");
        const note = "Record what happened; this is a note.";
        const commentResponse = () => page.waitForResponse(r =>
          r.request().method() === "POST" && new URL(r.url()).pathname.endsWith("/comments"));
        await editor.fill(note);
        const noteSaved = commentResponse();
        await send.click();
        const comment = await json<{ id: string; body: string }>(await noteSaved);
        expect(comment.body).toBe(note);
        await page.reload();
        await expect(page.getByText(note, { exact: true })).toBeVisible();
        const noteIssue = await readIssue();
        const statusAfterNote = noteIssue.status;
        // On the broken build with no prior run, wait for the unwanted admission before failing.
        if (statusAfterNote !== terminalStatus && !startLive) {
          await expect.poll(async () => (await runs()).length).toBeGreaterThan(0);
        }
        if (terminal === "Done") {
          await expect.poll(async () => (await runs()).map(({ wakeCommentId, status, processPid }) =>
            ({ wakeCommentId, status, started: !!processPid }))).toEqual([
            { wakeCommentId: comment.id, status: "running", started: true },
          ]);
          expect(await status()).toBe("in_progress");
          await json(await request.patch(taskApi, { data: { status: "cancelled" } }));
          return;
        }
        const afterNoteRuns = await runs();
        await testInfo.attach("note-readback", {
          body: JSON.stringify({ task: task.identifier, initialRunId, commentId: comment.id, status: statusAfterNote, intentId: noteIssue.interruption?.intentId, runs: afterNoteRuns }),
          contentType: "application/json",
        });
        expect(statusAfterNote, `saved note ${comment.id}; runs ${JSON.stringify(afterNoteRuns)}`).toBe(terminalStatus);
        expect(afterNoteRuns.map(({ id, status }) => ({ id, status }))).toEqual(expectedRuns);
        expect(noteIssue.interruption?.intentId ?? null).toBe(priorIntent);
        const queue = await json<{ entries: unknown[] }>(await request.get(`${taskApi}/queued-comments`));
        expect(queue.entries).toEqual([]);
        await expect(send).toHaveText("Add note");
        await expect(page.getByRole("button", { name: "Stop", exact: true })).toHaveCount(0);

        // A real interrupted legacy process has its own execution-recovery admission
        // rules. Check the explicit wake on the task without a prior run, so its
        // admission is not held by an unreconciled process outcome.
        if (startLive) return;
        const apiNote = "This is a note from a client without a composer.";
        await json(await request.post(`${taskApi}/comments`, { data: { body: apiNote } }));
        const patchNote = "This is a note sent with a task edit.";
        await json(await request.patch(taskApi, { data: { comment: patchNote, title: "Recorded outcome" } }));
        expect(await status()).toBe(terminalStatus);
        expect(await runStatuses()).toEqual([]);

        await editor.fill("Continue the task with this new instruction.");
        await page.getByRole("button", { name: "Send options" }).click();
        const reopenSaved = commentResponse();
        await page.getByRole("menuitem", { name: "Reopen and send" }).click();
        const reopened = await json<{ id: string }>(await reopenSaved);
        await expect.poll(async () => (await runs()).map(({ wakeCommentId, status, processPid }) =>
          ({ wakeCommentId, status, started: !!processPid }))).toEqual([
          { wakeCommentId: reopened.id, status: "running", started: true },
        ]);
        await page.reload();
        await expect(page.getByText("Continue the task with this new instruction.", { exact: true })).toBeVisible();
        const reopenedRuns = await runs();
        expect(reopenedRuns).toHaveLength(1);
        expect(reopenedRuns[0]?.wakeCommentId).toBe(reopened.id);
        expect(await status()).toBe("in_progress");
        await testInfo.attach("reopen-readback", {
          body: JSON.stringify({ task: task.identifier, commentId: reopened.id, status: await status(), runs: reopenedRuns }),
          contentType: "application/json",
        });
        await json(await request.patch(taskApi, { data: { status: "cancelled" } }));
      });
    }
  });
}
