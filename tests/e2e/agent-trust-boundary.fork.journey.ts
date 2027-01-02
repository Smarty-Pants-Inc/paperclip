import { expect, test } from "@playwright/test";
import { json, setup } from "./agent-configuration.shared";

test.use({ trace: "off", screenshot: "off", video: "off" });

for (const [device, viewport] of Object.entries({
  desktop: { width: 1280, height: 900 },
  phone: { width: 390, height: 844 },
})) {
  test(`low-trust review removes hiring rights and replaces the previous scope on ${device}`, async ({ page, request }) => {
    await page.setViewportSize(viewport);
    const { company, agent, url } = await setup(request);
    const companyPath = `/api/companies/${company.id}`;
    const agentPath = `/api/agents/${agent.id}`;
    try {
      const project = await json(await request.post(`${companyPath}/projects`, { data: { name: "First review" } }));
      const issue = await json(await request.post(`${companyPath}/issues`, { data: { title: "Second review", status: "backlog" } }));
      await json(await request.patch(`${agentPath}/permissions`, { data: { canCreateAgents: true, canAssignTasks: true } }));
      const key = await request.post(`${agentPath}/keys`, { data: { name: "Review test" } });
      expect(key.status()).toBe(201);
      const { token } = await key.json();
      const create = (name: string) => request.post(`${companyPath}/agents`, {
        headers: { Authorization: `Bearer ${token}` },
        data: { name, role: "engineer", reportsTo: agent.id, adapterType: "process",
          runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } },
      });
      const before = await create("Before review");
      expect(before.status(), before.ok() ? undefined : (await before.json()).error).toBe(201);

      await page.goto(`${url}/permissions`);
      const low = page.getByRole("radio", { name: /^Low-trust review/ });
      const standard = page.getByRole("radio", { name: /^Standard/ });
      const permissions = async () => (await json(await request.get(agentPath))).permissions;
      const save = async (change: () => Promise<unknown>) => {
        const saved = page.waitForResponse(r => r.request().method() === "PATCH"
          && new URL(r.url()).pathname === `${agentPath}/permissions`);
        await change();
        expect((await saved).ok()).toBe(true);
      };
      await expect(standard).toBeChecked();
      await save(() => low.click());
      await expect(low).toBeChecked();
      expect(await permissions()).toMatchObject({ trustPreset: "low_trust_review", canCreateAgents: false });
      expect((await create("After review")).status()).toBe(403);

      const type = page.getByRole("combobox").filter({ has: page.getByRole("option", { name: "Root issue" }) });
      const target = page.getByRole("combobox").filter({ has: page.getByRole("option", { name: "Select boundary" }) });
      await type.selectOption("project");
      await save(() => target.selectOption(project.id));
      // The PATCH completes before the agent refetch. Wait for the page to show the saved scope.
      await expect(page.getByRole("button", { name: "Clear boundary" })).toBeVisible();
      await expect(target).toHaveValue(project.id);
      expect((await permissions()).authorizationPolicy.trustBoundary.projectIds).toEqual([project.id]);
      await type.selectOption("root_issue");
      await save(() => target.selectOption(issue.id));
      await expect(target).toHaveValue(issue.id);
      await page.reload();
      await expect(low).toBeChecked();
      await expect(target).toHaveValue(issue.id);
      const boundary = (await permissions()).authorizationPolicy.trustBoundary;
      expect(boundary).toMatchObject({ companyId: company.id, rootIssueId: issue.id });
      expect(boundary.projectIds).toBeUndefined();
      await save(() => standard.click());
      await expect(standard).toBeChecked();
      expect((await permissions()).authorizationPolicy).toEqual({});
    } finally {
      await json(await request.delete(companyPath));
    }
  });
}
