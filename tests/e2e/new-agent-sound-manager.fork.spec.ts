import { expect, test, type APIResponse } from "@playwright/test";

async function json(response: APIResponse) {
  expect(response.ok(), `${response.status()}: ${await response.text()}`).toBe(true);
  return response.json();
}

const devices = [
  ["computer", { width: 1280, height: 800 }],
  ["phone", { width: 390, height: 844 }],
] as const;

// A person names a new agent. The page puts it under the CEO, unless the CEO's own reporting line is broken: the
// server saves nobody under such a line, so the page must not propose it.
for (const [device, viewport] of devices) {
  test(`a new agent is put under the CEO only while the CEO's reporting line is sound (${device})`, async ({ page, request }) => {
    test.setTimeout(90_000);
    await page.setViewportSize(viewport);
    const company = await json(await request.post("/api/companies", { data: { name: `Reporting line ${device} ${Date.now()}` } }));
    const add = async (name: string, role: string) => json(await request.post(`/api/companies/${company.id}/agents`, {
      data: { name, role, adapterType: "process", adapterConfig: { command: "true" } },
    }));
    const owner = await add("Former owner", "general");
    const ceo = await add("Chief", "ceo");
    await json(await request.patch(`/api/agents/${ceo.id}`, { data: { reportsTo: owner.id } }));

    const nameNewAgent = async (name: string) => {
      await page.goto(`/${company.issuePrefix}/agents/new`, { waitUntil: "domcontentloaded" });
      await page.getByRole("textbox", { name: "Agent name" }).fill(name);
      await page.getByRole("button", { name: "Choose adapter" }).click();
      await expect(page.getByRole("heading", { name: "Choose an adapter" })).toBeVisible();
      const saved = (await json(await request.get(`/api/companies/${company.id}/agents`)))
        .find((agent: { name: string }) => agent.name === name);
      return saved.reportsTo as string | null;
    };

    expect(await nameNewAgent("Under the chief")).toBe(ceo.id);
    await json(await request.post(`/api/agents/${owner.id}/terminate`, { data: {} }));
    expect(await nameNewAgent("Under nobody")).toBeNull();
    await expect(page.getByRole("alert")).toHaveCount(0);
  });
}
