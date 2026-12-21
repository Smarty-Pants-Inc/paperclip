import { expect, test, type APIRequestContext, type Page } from "@playwright/test";

type Appearance = "current" | "refreshed";

async function seedMadeUpCompany(request: APIRequestContext) {
  const company = await (await request.post("/api/companies", {
    data: { name: `Accessible names ${Date.now()}` },
  })).json();
  const goalResponse = await request.post(`/api/companies/${company.id}/goals`, {
    data: { title: "Publish the field guide", status: "planned", level: "task" },
  });
  expect(goalResponse.ok(), `create goal failed ${goalResponse.status()}: ${await goalResponse.text()}`).toBe(true);
  const projectResponse = await request.post(`/api/companies/${company.id}/projects`, {
    data: { name: "Field guide" },
  });
  expect(projectResponse.ok(), `create project failed ${projectResponse.status()}: ${await projectResponse.text()}`).toBe(true);
  const project = await projectResponse.json();
  const agentResponse = await request.post(`/api/companies/${company.id}/agents`, {
    data: {
      name: "Guide editor",
      adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "process.exit(0)"], graceSec: 1 },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    },
  });
  expect(agentResponse.ok(), `create agent failed ${agentResponse.status()}: ${await agentResponse.text()}`).toBe(true);
  const agent = await agentResponse.json();
  return {
    company,
    project,
    agent,
    cleanup: async () => {
      await request.delete(`/api/companies/${company.id}`).catch(() => undefined);
    },
  };
}

async function useAppearance(page: Page, appearance: Appearance) {
  await page.addInitScript((mode: string) => {
    window.localStorage.setItem("paperclip.legacy-ui", mode === "refreshed" ? "false" : "true");
  }, appearance);
}

async function expectNamedControls(page: Page, fixture: Awaited<ReturnType<typeof seedMadeUpCompany>>, appearance: Appearance) {
  const prefix = fixture.company.issuePrefix;

  // New goal dialog: expand/restore and close controls.
  await page.goto(`/${prefix}/goals`);
  await page.getByRole("button", { name: "New Goal", exact: true }).click();
  await expect(page.getByPlaceholder("Goal title")).toBeVisible();
  const NewGoalDialog = page.getByRole("dialog");
  await expect(NewGoalDialog.getByRole("button", { name: "Expand dialog", exact: true })).toBeVisible();
  await NewGoalDialog.getByRole("button", { name: "Expand dialog", exact: true }).click();
  await expect(NewGoalDialog.getByRole("button", { name: "Restore dialog", exact: true })).toBeVisible();
  await expect(NewGoalDialog.getByRole("button", { name: "Close", exact: true })).toBeVisible();
  await NewGoalDialog.getByRole("button", { name: "Close", exact: true }).click();
  await expect(page.getByPlaceholder("Goal title")).toHaveCount(0);

  // Project detail: icon picker search field.
  await page.goto(`/${prefix}/projects/${fixture.project.urlKey ?? fixture.project.id}`);
  await page.getByRole("button", { name: "Change project icon and color", exact: true }).click();
  await expect(page.getByRole("textbox", { name: "Search icons", exact: true })).toBeVisible();

  // Company settings: organization name, description, logo and a hint tooltip trigger.
  await page.goto(`/${prefix}/company/settings`);
  await expect(page.getByRole("textbox", { name: "Organization name", exact: true })).toBeVisible();
  await expect(page.getByRole("textbox", { name: "Description", exact: true })).toBeVisible();
  await expect(page.getByRole("button", { name: "Logo", exact: true })).toBeVisible();
  await expect(page.getByRole("button", { name: "The display name for your organization.", exact: true })).toBeVisible();

  // Company import: target and collision strategy selects.
  await page.goto(`/${prefix}/company/import`);
  await expect(page.getByRole("combobox", { name: "Target", exact: true })).toBeVisible();
  await expect(page.getByRole("combobox", { name: "Collision strategy", exact: true })).toBeVisible();

  // Agent detail permissions: capability toggles.
  await page.goto(`/${prefix}/agents/${fixture.agent.id}/permissions`);
  await expect(page.getByRole("switch", { name: "Can create new agents", exact: true })).toBeVisible();
  await expect(page.getByRole("switch", { name: "Can create/import skills", exact: true })).toBeVisible();
  await expect(page.getByRole("switch", { name: "Can assign tasks", exact: true })).toBeVisible();

  test.info().annotations.push({ type: "appearance", description: appearance });
}

for (const appearance of ["current", "refreshed"] as const) {
  test(`icon-only controls expose stable accessible names in the ${appearance} appearance`, async ({ page, request }) => {
    test.setTimeout(120_000);
    const fixture = await seedMadeUpCompany(request);
    try {
      await page.setViewportSize({ width: 1440, height: 900 });
      await useAppearance(page, appearance);
      await expectNamedControls(page, fixture, appearance);
    } finally {
      await fixture.cleanup();
    }
  });
}
