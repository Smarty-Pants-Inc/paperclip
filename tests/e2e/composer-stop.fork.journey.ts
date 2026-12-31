// Fork journey: a copy of composer-stop.spec.ts for this fork (see playwright-composer-stop.fork.config.ts).
// Run it with that config, PAPERCLIP_STOP_FAKE_CODEX and PAPERCLIP_RUNNER_BINARY. The e2e shards run
// the upstream spec, so the whole file is skipped where the built fixture is not named.
import { readFile, writeFile } from "node:fs/promises";
import {
  test,
  expect,
  type APIRequestContext,
  type APIResponse,
  type Page,
} from "@playwright/test";

async function json(response: APIResponse) {
  const text = await response.text();
  expect(response.ok(), `${response.url()}: ${response.status()} ${text}`).toBe(
    true,
  );
  return JSON.parse(text);
}
async function task(
  request: APIRequestContext,
  companyId: string,
  data: Record<string, unknown>,
) {
  return json(
    await request.post(`/api/companies/${companyId}/issues`, {
      data: { title: "Composer stop acceptance", status: "backlog", ...data },
    }),
  );
}
async function running(
  request: APIRequestContext,
  issueId: string,
  adapter: "process" | "paperclip_runner",
) {
  let run:
    | { id: string; status: string; runtimeMode?: string; processPid?: number }
    | undefined;
  await expect
    .poll(
      async () => {
        const runs = await json(
          await request.get(`/api/issues/${issueId}/live-runs`),
        );
        run = runs.find(
          (candidate: { status: string }) => candidate.status === "running",
        );
        return !!run;
      },
      { timeout: 30_000 },
    )
    .toBe(true);
  let fullRun = await json(await request.get(`/api/heartbeat-runs/${run!.id}`));
  await expect
    .poll(
      async () => {
        fullRun = await json(
          await request.get(`/api/heartbeat-runs/${run!.id}`),
        );
        return fullRun.runtimeMode;
      },
      { timeout: 15_000 },
    )
    .toBe(adapter === "process" ? "legacy" : "native");
  if (adapter === "process") {
    await expect
      .poll(
        async () => {
          fullRun = await json(
            await request.get(`/api/heartbeat-runs/${run!.id}`),
          );
          return fullRun.processPid;
        },
        { timeout: 15_000 },
      )
      .toBeTruthy();
  }
  return fullRun;
}
async function reconcileDemoExecution(
  request: APIRequestContext,
  issueId: string,
  runId: string,
) {
  // These deterministic fixtures only print output. No external action occurred.
  // Master requires recorded outcomes before a cancelled provider can restart.
  const activity = await json(
    await request.get(`/api/issues/${issueId}/activity`),
  );
  const settled = activity.find(
    (entry: { action: string; runId: string }) =>
      entry.action === "issue.execution_recovery_settled" &&
      entry.runId === runId,
  );
  const recovery = await json(
    await request.get(`/api/issues/${issueId}/recovery-actions`),
  );
  const actionId = recovery.active?.id ?? settled?.details?.recoveryActionId;
  expect(actionId).toBeTruthy();
  await json(
    await request.post(`/api/issues/${issueId}/recovery-actions/resolve`, {
      data: {
        actionId,
        outcome: "restored",
        sourceIssueStatus: "todo",
        executionReconciliation: {
          runId,
          providerStopped: true,
          actionOutcome: "not_performed",
          outcomeEvidence:
            "The deterministic acceptance fixture only emits console/protocol output. The verified stopped process performed no external actions.",
        },
      },
    }),
  );
}

async function menu(page: Page, action: string) {
  await page
    .getByRole("button", { name: "More task actions", exact: true })
    .click();
  await page
    .locator('[data-slot="popover-content"]')
    .getByRole("button", { name: action, exact: true })
    .click();
}
function processAlive(pid: number) {
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
}

test.setTimeout(120_000);

test.skip(!process.env.PAPERCLIP_STOP_FAKE_CODEX, "Set PAPERCLIP_STOP_FAKE_CODEX and PAPERCLIP_RUNNER_BINARY for real runnerd.");

// The Runner's case only. The e2e shards run the process case from the upstream spec.
for (const adapter of ["paperclip_runner"] as ("process" | "paperclip_runner")[]) {
  test(`${adapter}: queue, composer Stop, subtree pause/cancel, and resume`, async ({
    page,
    request,
  }, testInfo) => {
    test.skip(
      adapter === "paperclip_runner" && !process.env.PAPERCLIP_STOP_FAKE_CODEX,
      "Set PAPERCLIP_STOP_FAKE_CODEX and PAPERCLIP_RUNNER_BINARY for real runnerd with the deterministic provider.",
    );
    const company = await json(
      await request.post("/api/companies", {
        data: { name: `Composer Stop ${adapter} ${Date.now()}` },
      }),
    );
    const originalSettings = await json(
      await request.get("/api/instance/settings/experimental"),
    );
    const statusMetadata: Record<string, string | null>[] = [];
    page.on("websocket", (socket) => {
      socket.on("framereceived", ({ payload: frame }) => {
        try {
          const event = JSON.parse(
            typeof frame === "string" ? frame : frame.toString("utf8"),
          );
          if (
            event.companyId !== company.id ||
            event.type !== "heartbeat.run.status"
          )
            return;
          // Retain only scalar status routing evidence for this owned company,
          // never raw frames, provider output, errors, or tool payloads.
          const entry: Record<string, string | null> = {};
          for (const key of [
            "runId",
            "agentId",
            "status",
            "issueId",
            "deliveryId",
            "startedAt",
            "finishedAt",
          ] as const) {
            const value = event.payload?.[key];
            if (value === null || typeof value === "string") entry[key] = value;
          }
          if (typeof event.createdAt === "string")
            entry.eventCreatedAt = event.createdAt;
          statusMetadata.push(entry);
        } catch {
          // Non-JSON frames are irrelevant and are not retained.
        }
      });
    });
    try {
      const needsSettingsPatch =
        originalSettings.enableClassicTaskInterface !== false ||
        originalSettings.enableNativeRunner !== true;
      if (needsSettingsPatch) {
        await json(
          await request.patch("/api/instance/settings/experimental", {
            data: { enableClassicTaskInterface: false, enableNativeRunner: true },
          }),
        );
      }
      await page.route("**/api/instance/settings/experimental", async (route) => {
        const response = await route.fetch();
        const settings = await response.json();
        await route.fulfill({
          response,
          json: { ...settings, enableClassicTaskInterface: false, enableNativeRunner: true },
        });
      });
      async function agent(name: string) {
        return json(
          await request.post(`/api/companies/${company.id}/agents`, {
            data: {
              name,
              role: "engineer",
              adapterType: adapter,
              adapterConfig:
                adapter === "process"
                  ? {
                      command: process.execPath,
                      args: [
                        "-e",
                        "console.log('stop fixture ready'); setInterval(() => console.log('working'), 200);",
                      ],
                      // The child only runs this script; server-only fixture
                      // loaders must not follow NODE_OPTIONS into the adapter.
                      env: { NODE_OPTIONS: "" },
                      graceSec: 1,
                    }
                  : { provider: "codex", model: "gpt-5.1-codex-mini" },
              runtimeConfig: {
                heartbeat: { enabled: false, wakeOnDemand: true },
              },
            },
          }),
        );
      }
      const owner = await agent("Stop fixture parent");
      // Fork evidence: record the agent lifecycle transition while the queued
      // run waits for setup verification, so the run claim can be compared
      // against the agent reaching ready.
      const lifecycleTrace: { at: string; lifecycleState: string; status: string }[] = [];
      let lifecycleDone = false;
      const lifecycleWatcher = (async () => {
        while (!lifecycleDone) {
          try {
            const state = await json(await request.get(`/api/agents/${owner.id}`));
            const sample = {
              at: new Date().toISOString(),
              lifecycleState: String(state.lifecycleState ?? ""),
              status: String(state.status ?? ""),
            };
            const previous = lifecycleTrace.at(-1);
            if (
              !previous ||
              previous.lifecycleState !== sample.lifecycleState ||
              previous.status !== sample.status
            ) {
              lifecycleTrace.push(sample);
            }
          } catch {
            // The isolated server can briefly reject reads while minting the key.
          }
          await new Promise((resolve) => setTimeout(resolve, 25));
        }
      })();
      const childOwner = await agent("Stop fixture child");
      const otherOwner = await agent("Stop fixture unrelated");
      const parent = await task(request, company.id, {
        assigneeAgentId: owner.id,
      });
      const child = await task(request, company.id, {
        title: "Child work",
        parentId: parent.id,
        assigneeAgentId: childOwner.id,
      });
      const completed = await task(request, company.id, {
        title: "Finished child",
        parentId: parent.id,
        status: "done",
      });
      const other = await task(request, company.id, {
        title: "Unrelated work",
        assigneeAgentId: otherOwner.id,
      });
      for (const issue of [parent, child, other])
        await json(
          await request.patch(`/api/issues/${issue.id}`, {
            data: { status: "todo" },
          }),
        );
      const parentRun = await running(request, parent.id, adapter);
      lifecycleDone = true;
      await lifecycleWatcher;
      const readyAt = lifecycleTrace.find(
        (sample) => sample.lifecycleState === "ready",
      )?.at;
      const observedReady = await json(
        await request.get(`/api/agents/${owner.id}`),
      );
      console.log(
        `[composer-stop lifecycle] adapter=${adapter} agent=${owner.id} states=${lifecycleTrace
          .map((sample) => `${sample.at}:${sample.lifecycleState}/${sample.status}`)
          .join(",")} readyAt=${readyAt ?? "unobserved"} runStartedAt=${parentRun.startedAt} runObservedAt=${new Date().toISOString()}`,
      );
      await testInfo.attach(`${adapter}-agent-lifecycle`, {
        body: JSON.stringify(
          { agentId: owner.id, lifecycleTrace, readyAt, runStartedAt: parentRun.startedAt, observedReady },
          null,
          2,
        ),
        contentType: "application/json",
      });
      if (adapter === "paperclip_runner") {
        expect(observedReady.lifecycleState).toBe("ready");
        expect(readyAt).toBeTruthy();
      }
      const childRun = await running(request, child.id, adapter);
      const otherRun = await running(request, other.id, adapter);
      if (adapter === "paperclip_runner") {
        // A run row becomes live before its provider turn starts. Prove that the
        // deterministic provider is active before attempting interruption.
        await expect
          .poll(
            async () => {
              const calls = await readFile(
                process.env.PAPERCLIP_STOP_CODEX_LOG!,
                "utf8",
              ).catch(() => "");
              return calls.split("turn/start").length - 1;
            },
            { timeout: 30_000 },
          )
          .toBeGreaterThanOrEqual(3);
      }
      expect(parentRun.runtimeMode).toBe(
        adapter === "process" ? "legacy" : "native",
      );
      await page.goto(`/${company.issuePrefix}/issues/${parent.identifier}`);
      const stop = page.getByRole("button", { name: "Stop", exact: true });
      await expect(stop).toBeVisible({ timeout: 30_000 });
      const editor = page.getByRole("textbox", { name: "editable markdown" });
      await editor.fill("Please check mobile too.");
      // Stop remains available beside Send while typing a draft so the user can
      // stop a booting or active run without losing their draft text.
      await expect(stop).toBeVisible();
      const send = page.getByRole("button", { name: "Send", exact: true });
      await expect(send).toBeVisible();
      await send.click();
      await expect(send).toHaveCount(0);
      await expect(page.getByRole("button", { name: "Posting...", exact: true })).toHaveCount(0);
      await expect(stop).toBeVisible();
      await expect.poll(async () => {
        const comments = await json(
          await request.get(`/api/issues/${parent.id}/comments`),
        );
        return JSON.stringify(comments);
      }).toContain("Please check mobile too.");
      await expect.poll(async () => {
        const queue = await json(
          await request.get(`/api/issues/${parent.id}/queued-comments`),
        );
        return JSON.stringify(queue.entries);
      }).toContain("Please check mobile too.");
      if (adapter === "paperclip_runner") {
        // Release the fork wrapper's real turn now that the follow-up is held
        // in the queue, then wait until the provider turn is active so Stop
        // exercises a live interrupt.
        await writeFile(process.env.PAPERCLIP_STOP_CODEX_RELEASE!, "release\n");
        await expect
          .poll(
            async () => {
              const events = await json(
                await request.get(
                  `/api/heartbeat-runs/${parentRun.id}/events?limit=200`,
                ),
              );
              const list = Array.isArray(events) ? events : events.events ?? [];
              return list.some((event: Record<string, unknown>) =>
                ["turn.started", "turn.accepted"].includes(
                  String(event.eventType ?? event.type),
                ),
              );
            },
            { timeout: 20_000 },
          )
          .toBe(true);
      }

      let dispatchedAt = 0;
      page.on("request", (req) => {
        if (req.method() === "POST" && req.url().endsWith(`/heartbeat-runs/${parentRun.id}/cancel`))
          dispatchedAt = Date.now();
      });
      const clickedAt = Date.now();
      await stop.click();
      await expect(page.getByRole("dialog")).toHaveCount(0);
      await expect(
        page.getByRole("button", { name: "Dismiss notification" }),
      ).toHaveCount(0);
      await expect.poll(async () =>
        (await json(await request.get(`/api/heartbeat-runs/${parentRun.id}`))).status,
        { timeout: 35_000 },
      ).toBe("cancelled");
      const stoppedAt = Date.now();
      expect(dispatchedAt - clickedAt).toBeLessThan(2000);
      expect(dispatchedAt).toBeGreaterThan(0);
      if (adapter === "process") {
        expect(parentRun.processPid).toBeTruthy();
        await expect
          .poll(() => processAlive(parentRun.processPid), { timeout: 3000 })
          .toBe(false);
        await expect
          .poll(() => processAlive(childRun.processPid), { timeout: 3000 })
          .toBe(true);
      } else {
        const finalRun = await json(
          await request.get(`/api/heartbeat-runs/${parentRun.id}`),
        );
        expect(finalRun.resultJson?.nativeCancellation?.dispatchState).toBe(
          "acknowledged",
        );
        expect(
          await readFile(process.env.PAPERCLIP_STOP_CODEX_LOG!, "utf8"),
        ).toContain("turn/interrupt");
      }
      await testInfo.attach(`${adapter}-timing`, {
        body: JSON.stringify({
          clickToRequestMs: dispatchedAt - clickedAt,
          requestToStoppedMs: stoppedAt - dispatchedAt,
        }),
        contentType: "application/json",
      });
      expect(
        (await json(await request.get(`/api/issues/${parent.id}/tree-control/state`))).activePauseHold,
      ).toBeNull();
      expect((await json(await request.get(`/api/heartbeat-runs/${childRun.id}`))).status).toBe("running");
      await expect(editor).toBeVisible();
      await expect(page.getByText("Subtree is paused.", { exact: true })).toHaveCount(0);
      // Pausing future work is a separate, explicit subtree action.
      await menu(page, "Pause subtree");
      await expect(page.getByRole("dialog")).toHaveCount(0);
      await expect.poll(async () => (await json(await request.get(`/api/heartbeat-runs/${childRun.id}`))).status,
        { timeout: 35_000 }).toBe("cancelled");
      if (adapter === "process") {
        await expect.poll(() => processAlive(childRun.processPid), { timeout: 3000 }).toBe(false);
      }
      expect(
        (
          await json(
            await request.get(`/api/issues/${parent.id}/tree-control/state`),
          )
        ).activePauseHold,
      ).toBeTruthy();
      expect(
        (await json(await request.get(`/api/heartbeat-runs/${otherRun.id}`)))
          .status,
      ).toBe("running");
      await expect(
        page.getByText("Subtree is paused.", { exact: true }),
      ).toBeVisible();
      await expect(
        page.getByRole("button", { name: "Dismiss notification" }),
      ).toHaveCount(0);
      if (adapter === "paperclip_runner") {
        // Fork copy of the upstream spec: this fork intentionally draws a
        // person's Stop with the "Stopped after Ns" answer footer, native or
        // not (see `isPersonStoppedRun` and the TaskChatThread runner segment).
        // The upstream assertion predates that merge and still expects the
        // neutral "Run cancelled" marker for a person Stop.
        await expect(
          page.getByText(/^Stopped after \d+s$/),
        ).toBeVisible();
      }
      await page.reload();
      await expect(
        page.getByText("Subtree is paused.", { exact: true }),
      ).toBeVisible();
      // Cross the isolated server's ten-second scheduler interval and verify
      // no paused subtree task resumes on the tick.
      await new Promise((resolve) => setTimeout(resolve, 11_000));
      expect(
        await json(await request.get(`/api/issues/${parent.id}/live-runs`)),
      ).toEqual([]);
      expect(
        await json(await request.get(`/api/issues/${child.id}/live-runs`)),
      ).toEqual([]);
      if (adapter === "process") {
        // Stopped legacy runs settle asynchronously into the reconciliation gate
        // (status "blocked"). Wait for both tasks to settle so Resume preview
        // sees 0 wakeable agents instead of racing mid-transition.
        await expect.poll(async () => {
          const [parentIssue, childIssue] = await Promise.all([
            json(await request.get(`/api/issues/${parent.id}`)),
            json(await request.get(`/api/issues/${child.id}`)),
          ]);
          return [parentIssue.status, childIssue.status];
        }, { timeout: 30_000 }).toEqual(["blocked", "blocked"]);
      }
      await menu(page, "Resume subtree");
      const resumeDialog = page.getByRole("dialog");
      const resumeApply = resumeDialog.getByRole("button", {
        name: "Resume subtree",
        exact: true,
      });
      await expect(resumeApply).toBeEnabled();
      const resumeWake = resumeDialog.getByRole("checkbox");
      if (adapter === "process") {
        // Stopped legacy work is blocked pending reconciliation. Removing the
        // pause must not promise or request a wake through that recovery gate.
        await expect(resumeWake).toHaveAccessibleName("Wake affected agents (0)");
        await expect(resumeWake).toBeDisabled();
        await expect(resumeWake).not.toBeChecked();
      } else {
        await resumeWake.check();
      }
      await resumeApply.click();
      await expect(resumeDialog).toHaveCount(0);
      if (adapter === "process") {
        // Legacy processes lack runner stop/action proof, so releasing the hold
        // preserves their recovery gate until the fixture reconciles them.
        expect(await json(await request.get(`/api/issues/${parent.id}/live-runs`))).toEqual([]);
        expect(await json(await request.get(`/api/issues/${child.id}/live-runs`))).toEqual([]);
        await reconcileDemoExecution(request, parent.id, parentRun.id);
        await reconcileDemoExecution(request, child.id, childRun.id);
      }
      // A verified stopped native runner can honor the explicitly selected
      // Wake agents option without another manual reconciliation step.
      const resumedParentRun = await running(request, parent.id, adapter);
      const resumedChildRun = await running(request, child.id, adapter);
      expect(resumedParentRun.id).not.toBe(parentRun.id);
      expect(resumedChildRun.id).not.toBe(childRun.id);
      if (adapter === "paperclip_runner") {
        await expect.poll(async () => {
          const calls = await readFile(process.env.PAPERCLIP_STOP_CODEX_LOG!, "utf8");
          return calls.split("turn/start").length - 1;
        }, { timeout: 30_000 }).toBeGreaterThanOrEqual(5);
        await page.screenshot({ path: testInfo.outputPath("native-resumed.png"), fullPage: true });
      }
      await menu(page, "Pause subtree");
      await expect(page.getByRole("dialog")).toHaveCount(0);
      await expect(
        page.getByText("Subtree is paused.", { exact: true }),
      ).toBeVisible();
      await menu(page, "Cancel subtree...");
      const dialog = page.getByRole("dialog");
      await expect(
        dialog.getByRole("heading", { name: "Cancel subtree?" }),
      ).toBeVisible();
      await expect(
        dialog.locator('textarea, input[type="checkbox"]'),
      ).toHaveCount(0);
      await dialog.getByRole("button", { name: "Keep tasks" }).click();
      expect(
        (await json(await request.get(`/api/issues/${parent.id}`))).status,
      ).not.toBe("cancelled");
      await menu(page, "Cancel subtree...");
      await dialog
        .getByRole("button", { name: "Cancel 2 tasks", exact: true })
        .click();
      await expect
        .poll(
          async () =>
            (await json(await request.get(`/api/issues/${child.id}`))).status,
        )
        .toBe("cancelled");
      expect(
        (await json(await request.get(`/api/issues/${parent.id}`))).status,
      ).toBe("cancelled");
      expect(
        (await json(await request.get(`/api/issues/${completed.id}`))).status,
      ).toBe("done");
      expect(
        (await json(await request.get(`/api/heartbeat-runs/${otherRun.id}`)))
          .status,
      ).toBe("running");
      // The child was never opened, so no child run-history cache can hide a
      // missing task association. Observe this new run's retryable terminal
      // delivery before judging the final notification state.
      await expect
        .poll(
          () =>
            statusMetadata.find(
              (entry) =>
                entry.runId === resumedChildRun.id &&
                entry.status === "cancelled" &&
                typeof entry.deliveryId === "string" &&
                entry.deliveryId.length > 0,
            ),
          // The real status-delivery sweep runs every 15 seconds.
          { timeout: 20_000 },
        )
        .toMatchObject({
          runId: resumedChildRun.id,
          issueId: child.id,
          status: "cancelled",
        });
      await expect(
        page.getByRole("button", { name: "Dismiss notification" }),
      ).toHaveCount(0);
      await page.screenshot({
        path: testInfo.outputPath(`${adapter}-cancelled.png`),
      });
    } finally {
      const statusEvidence = JSON.stringify(statusMetadata, null, 2);
      // The company is disposable and scoped to this test invocation.
      await request.patch(`/api/companies/${company.id}`, {
        data: { status: "archived" },
      });
      if (
        originalSettings.enableClassicTaskInterface !== false ||
        originalSettings.enableNativeRunner !== true
      ) {
        await request.patch("/api/instance/settings/experimental", {
          data: {
            enableClassicTaskInterface:
              originalSettings.enableClassicTaskInterface,
            enableNativeRunner: originalSettings.enableNativeRunner,
          },
        });
      }
      await testInfo.attach("owned-company-status-metadata", {
        body: statusEvidence,
        contentType: "application/json",
      });
    }
  });
}
