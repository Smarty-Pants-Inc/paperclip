import { test, expect, type APIRequestContext } from "@playwright/test";

test.setTimeout(120_000);

const sandboxOnly = async (request: APIRequestContext, on: boolean) => {
  const answer = await request.patch("/api/instance/settings/experimental", { data: { enableManagedSandboxOnly: on } });
  expect(answer.ok(), await answer.text()).toBe(true);
};
const company = async (request: APIRequestContext, name: string) => {
  const answer = await request.post("/api/companies", { data: { name } });
  expect(answer.ok(), await answer.text()).toBe(true);
  return answer.json();
};

// Agents may run only in a managed sandbox and the server has none, as on a hosted server whose people work on
// their own computers. A person can still create a project, and a later outage is not mistaken for that case.
test("a person creates a project although no sandbox is set up, and an archived environment still refuses one", async ({ page, request }) => {
  const own = await company(request, "Without sandbox");
  await sandboxOnly(request, true);
  try {
    await page.goto(`/${own.issuePrefix}/projects`);
    await page.getByRole("button", { name: /new project|add project|create project/i }).first().click();
    const dialog = page.getByRole("dialog");
    await dialog.getByLabel("Project name").fill("Bakery");
    await dialog.getByLabel("Project name").press("Enter");
    // The dialog closes, or it stays open and says why.
    await expect.poll(async () => (await dialog.count()) === 0 ? "closed" : (await dialog.getByRole("alert").allInnerTexts()).join(" ") || "open",
      { timeout: 20_000 }).toBe("closed");
    await page.goto(`/${own.issuePrefix}/projects`);
    await expect(page.getByText("Bakery").first()).toBeVisible({ timeout: 20_000 });
    const [saved] = await (await request.get(`/api/companies/${own.id}/projects`)).json();
    expect(saved).toMatchObject({ name: "Bakery", executionWorkspacePolicy: null });

    // A local folder on the server stays refused.
    expect((await request.post(`/api/companies/${own.id}/projects`, { data: { name: "Folder", workspace: { name: "folder", cwd: "/tmp", isPrimary: true } } })).status()).toBe(422);

    // The server had a computer for its agents, and that computer is archived now.
    await sandboxOnly(request, false);
    const computer = await request.post(`/api/companies/${own.id}/environments`, { data: { name: "Build computer", driver: "ssh",
      config: { host: "build.example.test", port: 22, username: "agent", remoteWorkspacePath: "/srv/work", strictHostKeyChecking: true } } });
    expect(computer.ok(), await computer.text()).toBe(true);
    const archived = await request.patch(`/api/environments/${(await computer.json()).id}`, { data: { status: "archived" } });
    expect(archived.ok(), await archived.text()).toBe(true);
    await sandboxOnly(request, true);
    const refused = await request.post(`/api/companies/${own.id}/projects`, { data: { name: "During an outage" } });
    expect(refused.status()).toBe(409);
    expect(await refused.json()).toMatchObject({ code: "project_environment_unavailable" });
  } finally {
    await sandboxOnly(request, false);
  }
});
