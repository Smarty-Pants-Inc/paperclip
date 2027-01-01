import { expect, test, type APIRequestContext } from "@playwright/test";

// Fork journey. The upstream multi-user spec still expects the old Company Settings layout
// (standalone Team and Invites sections on /company/settings, old data-testids) and a literal
// "human" label on the invite landing page. Today the Team section is on General settings, the
// Invites section is the Invites tab of Members, and a human invite landing names the requested
// role. These cases check those four behaviours on today's screens. The upstream spec also expects
// people to change their own role and status, which the server refuses; the last case checks that.
// Run: pnpm exec playwright test --config tests/e2e/playwright-multiuser-settings.config.ts

async function createCompany(request: APIRequestContext) {
  const name = `MU-Settings-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
  const res = await request.post("/api/companies", { data: { name } });
  expect(res.ok()).toBe(true);
  const company = (await res.json()) as { id: string; name: string; issuePrefix: string | null };
  return { ...company, prefix: company.issuePrefix ?? company.id };
}

async function createHumanInvite(request: APIRequestContext, companyId: string, role = "operator") {
  const res = await request.post(`/api/companies/${companyId}/invites`, {
    data: { allowedJoinTypes: "human", humanRole: role },
  });
  expect(res.ok()).toBe(true);
  return (await res.json()) as { token: string; inviteUrl: string };
}

test.describe("Multi-user settings journey", () => {
  test("Company Settings UI: shows the Team section on General and the Invites section on Members", async ({
    page,
    request,
  }) => {
    const company = await createCompany(request);

    await page.goto(`/${company.prefix}/company/settings`);
    await expect(page.getByRole("heading", { name: "General", exact: true })).toBeVisible({
      timeout: 20_000,
    });
    await expect(page.getByTestId("company-settings-team-section")).toBeVisible();
    await expect(page.getByTestId("company-settings-team-section").getByText(/hiring/i)).toBeVisible();

    await page.goto(`/${company.prefix}/company/settings/members`);
    await expect(page.getByRole("heading", { name: "Organization Members", exact: true })).toBeVisible({
      timeout: 20_000,
    });
    await page.getByRole("tab", { name: "Invites", exact: true }).click();
    await expect(page.getByRole("heading", { name: "Invite a person", exact: true })).toBeVisible();
  });

  test("Company Settings UI: shows human invite creation controls", async ({ page, request }) => {
    const company = await createCompany(request);

    await page.goto(`/${company.prefix}/company/settings/members?tab=invites`);
    await expect(page.getByRole("heading", { name: "Invite a person", exact: true })).toBeVisible({
      timeout: 20_000,
    });
    await expect(page.getByRole("button", { name: "Create invite", exact: true })).toBeVisible();
    await expect(page.getByText("Choose a role", { exact: true })).toBeVisible();

    const operatorRole = page.getByRole("radio", { name: /^Operator\b/ });
    await expect(operatorRole).toBeVisible();
    await expect(operatorRole).toBeChecked();
    await expect(page.getByRole("radio", { name: /^Viewer\b/ })).toBeVisible();
    await expect(page.getByRole("radio", { name: /^Admin\b/ })).toBeVisible();
    await expect(page.getByRole("radio", { name: /^Owner\b/ })).toBeVisible();
  });

  test("Company Settings UI: can create human invite and shows URL", async ({ page, request }) => {
    const company = await createCompany(request);

    await page.goto(`/${company.prefix}/company/settings/members?tab=invites`);
    await expect(page.getByRole("heading", { name: "Invite a person", exact: true })).toBeVisible({
      timeout: 20_000,
    });
    await page.getByRole("button", { name: "Create invite", exact: true }).click();

    const urlField = page.getByLabel("Latest invite URL", { exact: true });
    await expect(urlField).toBeVisible({ timeout: 20_000 });
    await expect(urlField).toHaveValue(/\/invite\/pcp_invite_/);
    await expect(page.getByText("Latest invite link", { exact: true })).toBeVisible();
  });

  test("Invite Landing UI: invite landing names the requested human role", async ({ page, request }) => {
    const company = await createCompany(request);
    const invite = await createHumanInvite(request, company.id);

    // In local_trusted the page does not wait for the organization list before it decides that the visitor
    // is not a member. When the invite summary arrives first, it accepts the invite by itself and leaves.
    // That is not what this case is about, so the summary is answered after the list.
    const listed = page.waitForEvent("requestfinished", (req) => new URL(req.url()).pathname === "/api/companies");
    await page.route(`**/api/invites/${invite.token}`, async (route) => {
      await listed;
      await route.continue();
    });
    await page.goto(`/invite/${invite.token}`);
    await expect(page.getByRole("heading", { name: `Join ${company.name}`, exact: true })).toBeVisible({
      timeout: 20_000,
    });
    const requestedAccess = page.getByText(/^Requested access$/i).locator("..");
    await expect(requestedAccess).toContainText("Operator");
    await expect(page.getByRole("button", { name: "Open organization", exact: true })).toBeVisible();
    await expect(page.getByText("Agent join request", { exact: true })).toHaveCount(0);
    await expect(page.getByRole("heading", { name: "Submit agent details", exact: true })).toHaveCount(0);
  });

  test("Member route: a person cannot change their own role or suspend themselves", async ({ request }) => {
    const company = await createCompany(request);
    const members = async () =>
      ((await (await request.get(`/api/companies/${company.id}/members`)).json()) as {
        members: { id: string; principalId: string; membershipRole: string; status: string }[];
      }).members;
    const self = (await members()).find((member) => member.principalId === "local-board");
    expect(self).toMatchObject({ membershipRole: "owner", status: "active" });

    for (const data of [{ membershipRole: "operator" }, { status: "suspended" }]) {
      const res = await request.patch(`/api/companies/${company.id}/members/${self!.id}`, { data });
      expect(res.status(), await res.text()).toBe(403);
      expect(await res.text()).toContain("You cannot remove yourself");
    }

    expect((await members()).find((member) => member.id === self!.id)).toMatchObject({
      membershipRole: "owner",
      status: "active",
    });
  });
});
