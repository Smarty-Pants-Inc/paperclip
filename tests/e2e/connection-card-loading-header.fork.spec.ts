import { expect, test, type APIRequestContext } from "@playwright/test";

type Json = Record<string, unknown>;
type Seed = { companyId: string; prefix: string };
type Agent = { id: string; name: string };

async function json<T = Json>(
  response: Awaited<ReturnType<APIRequestContext["get"]>>,
): Promise<T> {
  expect(
    response.ok(),
    `${response.url()} failed ${response.status()}: ${await response.text()}`,
  ).toBe(true);
  return (await response.json()) as T;
}

async function newCompany(request: APIRequestContext): Promise<Seed> {
  const company = await json<{ id: string; issuePrefix: string }>(
    await request.post("/api/companies", {
      data: { name: `Connection intent E2E ${Date.now()}` },
    }),
  );
  return { companyId: company.id, prefix: company.issuePrefix };
}

async function createAgent(
  request: APIRequestContext,
  companyId: string,
  name: string,
): Promise<Agent> {
  return await json<Agent>(
    await request.post(`/api/companies/${companyId}/agents`, {
      data: {
        name,
        role: "qa",
        title: "Connection intent fixture agent",
        capabilities: "Exercises deterministic connection intent wiring.",
        adapterType: "process",
        adapterConfig: {
          command: process.execPath,
          args: ["--input-type=module", "-e", "process.exit(0)"],
        },
      },
    }),
  );
}

async function waitForAgentRun(
  request: APIRequestContext,
  companyId: string,
  agentId: string,
) {
  let terminalRun = null as { id: string; status: string } | null;
  await expect
    .poll(
      async () => {
        const runs = await json<Array<{ id: string; status: string }>>(
          await request.get(
            `/api/companies/${companyId}/heartbeat-runs?agentId=${agentId}&limit=10`,
          ),
        );
        terminalRun =
          runs.find((run) => !["queued", "running"].includes(run.status)) ??
          null;
        return terminalRun?.status ?? null;
      },
      { timeout: 45_000 },
    )
    .toBe("succeeded");
  if (!terminalRun)
    throw new Error("Agent run completed without a run receipt");
  return terminalRun;
}

test("ordinary connection card keeps its setup header and Cancel while options load", async ({
  page,
  request,
}, testInfo) => {
  test.setTimeout(120_000);
  const seed = await newCompany(request);
  const agent = await createAgent(request, seed.companyId, "Connection requester");
  const script = `
const headers = { authorization: "Bearer " + process.env.PAPERCLIP_API_KEY, "content-type": "application/json", "x-paperclip-run-id": process.env.PAPERCLIP_RUN_ID };
const runResponse = await fetch(process.env.PAPERCLIP_API_URL + "/api/heartbeat-runs/" + process.env.PAPERCLIP_RUN_ID, { headers });
if (!runResponse.ok) throw new Error(await runResponse.text());
const run = await runResponse.json();
if (run.contextSnapshot?.interactionId) process.exit(0);
const post = async (url, body) => {
  const response = await fetch(url, { method: "POST", headers: { authorization: "Bearer " + process.env.PAPERCLIP_RUNTIME_TOOLS_TOKEN, "content-type": "application/json" }, body: JSON.stringify(body) });
  if (!response.ok) throw new Error(await response.text());
  return response.json();
};
const search = await post(process.env.PAPERCLIP_RUNTIME_TOOLS_CONNECTIONS_SEARCH_URL, { query: "Dropbox" });
if (!search.results.some(result => result.service === "dropbox")) throw new Error("Dropbox was not advertised");
const result = await post(process.env.PAPERCLIP_RUNTIME_TOOLS_CONNECTION_REQUEST_URL, { service: "dropbox" });
if (result.state !== "needs_user_action") throw new Error("Expected an inline connection card");
`;
  await json(await request.patch(`/api/agents/${agent.id}`, { data: {
    adapterConfig: { command: process.execPath, args: ["--input-type=module", "-e", script] }, replaceAdapterConfig: true,
  } }));
  const issue = await json<{ id: string; identifier: string }>(
    await request.post(`/api/companies/${seed.companyId}/issues`, {
      data: { title: "Connect Dropbox for the team", status: "in_progress", assigneeAgentId: agent.id },
    }),
  );
  await waitForAgentRun(request, seed.companyId, agent.id);
  const interactions = await json<Array<{ id: string; kind: string; status: string; payload: Json }>>(
    await request.get(`/api/issues/${issue.id}/interactions`),
  );
  const intent = interactions.find(interaction => interaction.kind === "connection_intent");
  expect(intent).toMatchObject({ status: "pending", payload: { serviceSlug: "dropbox", serviceName: "Dropbox" } });

  let releaseOptions!: () => void;
  const optionsGate = new Promise<void>(resolve => { releaseOptions = resolve; });
  let markOptionsRequested!: () => void;
  const optionsRequested = new Promise<void>(resolve => { markOptionsRequested = resolve; });
  await page.route("**/api/connection-intents/*/setup-options", async route => {
    markOptionsRequested();
    await optionsGate;
    await route.continue();
  });

  const measure = async () => page.evaluate(() => {
    const dialog = document.querySelector('[role="dialog"]');
    const title = dialog?.querySelector("h1") ?? null;
    const cancel = dialog
      ? Array.from(dialog.querySelectorAll("button")).find(button => button.textContent?.trim() === "Cancel") ?? null
      : null;
    const header = title?.closest("div.mb-6") ?? null;
    const box = (element: Element | null) => {
      if (!element) return null;
      const rect = element.getBoundingClientRect();
      return { x: rect.x, y: rect.y, width: rect.width, height: rect.height };
    };
    const dialogBox = box(dialog);
    const relative = (element: Element | null) => {
      const rect = box(element);
      if (!rect || !dialogBox) return null;
      return {
        x: rect.x - dialogBox.x,
        y: rect.y - dialogBox.y,
        width: rect.width,
        height: rect.height,
      };
    };
    return {
      viewport: { width: window.innerWidth, height: window.innerHeight },
      dialog: dialogBox,
      header: relative(header),
      title: relative(title),
      cancel: relative(cancel),
      viewportTitle: box(title),
      viewportCancel: box(cancel),
    };
  });
  const settleDialog = async () => {
    await page.evaluate(() => document.fonts.ready);
    await page.waitForFunction(() => {
      const dialog = document.querySelector('[role="dialog"]');
      return Boolean(dialog) && dialog.getAnimations().every(animation => animation.playState !== "running");
    });
  };
  const assertSameBox = (
    label: string,
    loading: { x: number; y: number; width: number; height: number } | null,
    ready: { x: number; y: number; width: number; height: number } | null,
    tolerance = 1,
  ) => {
    expect(loading, `${label} loading box`).not.toBeNull();
    expect(ready, `${label} ready box`).not.toBeNull();
    for (const key of ["x", "y", "width", "height"] as const) {
      expect(
        Math.abs(loading![key] - ready![key]),
        `${label} ${key} loading=${loading![key]} ready=${ready![key]}`,
      ).toBeLessThanOrEqual(tolerance);
    }
  };

  try {
    await page.setViewportSize({ width: 1280, height: 720 });
    await page.goto(`/${seed.prefix}/issues/${issue.identifier}`);
    const card = page.getByTestId("connection-intent-focus-target").filter({ hasText: "Connection requester needs Dropbox" }).first();
    await expect(card).toBeVisible({ timeout: 30_000 });
    await optionsRequested;
    await card.getByRole("button", { name: "Connect", exact: true }).click();

    const dialog = page.getByRole("dialog");
    await expect(dialog.getByText(/Loading connection options/)).toBeVisible();
    const loadingTitle = dialog.getByRole("heading", { level: 1, name: "Connect Dropbox", exact: true });
    const loadingCancel = dialog.getByRole("button", { name: "Cancel", exact: true });
    await expect(loadingTitle).toBeVisible({ timeout: 5_000 });
    await expect(loadingCancel).toBeVisible({ timeout: 5_000 });

    await settleDialog();
    const loadingDesktop = await measure();
    await page.screenshot({ path: testInfo.outputPath("ordinary-connection-loading-desktop.png") });

    await page.setViewportSize({ width: 390, height: 844 });
    await settleDialog();
    const loadingPhone = await measure();
    await page.screenshot({ path: testInfo.outputPath("ordinary-connection-loading-phone.png") });

    await page.setViewportSize({ width: 1280, height: 720 });
    await settleDialog();
    releaseOptions();

    const readyAction = dialog.getByRole("button", { name: "Connect", exact: true });
    await expect(readyAction).toBeVisible({ timeout: 30_000 });
    await expect(dialog.getByText(/Loading connection options/)).toHaveCount(0);
    await expect(dialog.getByRole("heading", { level: 1, name: "Connect Dropbox", exact: true })).toBeVisible();
    await expect(dialog.getByRole("button", { name: "Cancel", exact: true })).toBeVisible();

    await settleDialog();
    const readyDesktop = await measure();
    await page.screenshot({ path: testInfo.outputPath("ordinary-connection-ready-desktop.png") });

    await page.setViewportSize({ width: 390, height: 844 });
    await settleDialog();
    const readyPhone = await measure();
    await page.screenshot({ path: testInfo.outputPath("ordinary-connection-ready-phone.png") });

    console.log("GEOMETRY", JSON.stringify({ loadingDesktop, readyDesktop, loadingPhone, readyPhone }));
    for (const [label, loading, ready] of [
      ["desktop", loadingDesktop, readyDesktop],
      ["phone", loadingPhone, readyPhone],
    ] as const) {
      expect(ready.viewport).toEqual(loading.viewport);
      expect(Math.abs(ready.dialog!.x - loading.dialog!.x)).toBeLessThanOrEqual(1);
      expect(Math.abs(ready.dialog!.width - loading.dialog!.width)).toBeLessThanOrEqual(1);
      assertSameBox(`${label} header`, loading.header, ready.header);
      assertSameBox(`${label} title`, loading.title, ready.title);
      assertSameBox(`${label} cancel`, loading.cancel, ready.cancel);
      assertSameBox(`${label} viewport title`, loading.viewportTitle, ready.viewportTitle, 0.5);
      assertSameBox(`${label} viewport cancel`, loading.viewportCancel, ready.viewportCancel, 0.5);
    }
  } finally {
    releaseOptions();
    await page.unrouteAll({ behavior: "ignoreErrors" });
  }
});
