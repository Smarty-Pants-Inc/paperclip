import { spawn, type ChildProcess } from "node:child_process";
import net from "node:net";
import path from "node:path";
import {
  test,
  expect,
  request as pwRequest,
  type APIRequestContext,
  type Page,
} from "@playwright/test";

/**
 * Invite role copy guard.
 *
 * The server's existing read route `GET /api/companies/:companyId/invites`
 * returns each invite's `defaultsPayload.human.grants`, which is populated from
 * `grantsForHumanRole(humanRole)`. This spec creates one invite per human role
 * as the local board owner, reads those grants back from that route, and then
 * checks that the role descriptions and "gets" text shown on both the company
 * invite screen and the invite lab page agree with them.
 *
 * The invite lab page is a Storybook story only (it is not registered in the
 * app router), so the spec starts the repository's Storybook dev server and
 * opens the story iframe in the same real browser.
 */

const PORT = Number(process.env.PAPERCLIP_E2E_PORT ?? 3199);
const BASE_URL = `http://127.0.0.1:${PORT}`;
const ROLES = ["owner", "admin", "operator", "viewer"] as const;
type Role = (typeof ROLES)[number];

const ROLE_GRANTS_READ_ROUTE = "GET /api/companies/:companyId/invites";
const INVITE_LAB_STORY_ID = "ux-labs-converted-test-pages--invite-and-access-flow";

const EXPECTED_GRANTS: Record<Role, string[]> = {
  owner: ["agents:create", "users:invite", "joins:approve"],
  admin: ["agents:create", "users:invite", "joins:approve"],
  operator: ["agents:create", "users:invite"],
  viewer: [],
};

type RoleRow = {
  role: Role;
  description: string;
  gets: string;
};

type ScreenCopy = {
  name: string;
  rows: Record<Role, RoleRow>;
};

let board: APIRequestContext;
let companyId = "";
let companyPrefix = "";
let grantsByRole: Record<Role, Set<string>> = {
  owner: new Set(),
  admin: new Set(),
  operator: new Set(),
  viewer: new Set(),
};

let storybookProcess: ChildProcess | undefined;
let storybookPort = 0;
let storybookExit: string | null = null;
let storybookLog = "";
const repoRoot = path.resolve(import.meta.dirname, "../..");

test.setTimeout(240_000);

function getFreePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = net.createServer();
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      const port = typeof address === "object" && address ? address.port : 0;
      server.close((error) => (error ? reject(error) : resolve(port)));
    });
  });
}

function appendStorybookLog(chunk: Buffer | string) {
  storybookLog = `${storybookLog}${chunk.toString()}`.slice(-16_000);
}

async function startStorybook() {
  storybookPort = await getFreePort();
  storybookExit = null;
  storybookLog = "";
  const storybookBin = path.join(repoRoot, "ui", "node_modules", ".bin", "storybook");
  storybookProcess = spawn(
    storybookBin,
    ["dev", "-p", String(storybookPort), "-c", "storybook/.storybook", "--ci", "--no-open"],
    {
      cwd: path.join(repoRoot, "ui"),
      env: {
        ...process.env,
        BROWSER: "none",
        DO_NOT_TRACK: "1",
        STORYBOOK_DISABLE_TELEMETRY: "1",
      },
      stdio: ["ignore", "pipe", "pipe"],
      detached: true,
    },
  );
  storybookProcess.stdout?.on("data", appendStorybookLog);
  storybookProcess.stderr?.on("data", appendStorybookLog);
  storybookProcess.once("exit", (code, signal) => {
    storybookExit = `code=${code ?? "null"} signal=${signal ?? "null"}`;
  });

  const deadline = Date.now() + 120_000;
  let lastError = "";
  while (Date.now() < deadline) {
    if (storybookExit) {
      throw new Error(`Storybook exited before becoming ready (${storybookExit}):\n${storybookLog}`);
    }
    try {
      const response = await fetch(`http://127.0.0.1:${storybookPort}/index.json`);
      if (response.ok) {
        const index = (await response.json()) as { entries?: Record<string, { id?: string }> };
        if (index.entries?.[INVITE_LAB_STORY_ID]) return;
      }
      lastError = `status ${response.status}`;
    } catch (error) {
      lastError = error instanceof Error ? error.message : String(error);
    }
    await new Promise((resolve) => setTimeout(resolve, 500));
  }
  throw new Error(`Storybook did not expose ${INVITE_LAB_STORY_ID} (${lastError}):\n${storybookLog}`);
}

async function stopStorybook() {
  const child = storybookProcess;
  storybookProcess = undefined;
  if (!child || child.pid === undefined || child.exitCode !== null) return;
  const pid = child.pid;
  const exited = new Promise<void>((resolve) => child.once("exit", () => resolve()));
  try {
    process.kill(-pid, "SIGTERM");
  } catch {
    try {
      child.kill("SIGTERM");
    } catch {
      /* already gone */
    }
  }
  await Promise.race([exited, new Promise((resolve) => setTimeout(resolve, 5_000))]);
  if (child.exitCode === null) {
    try {
      process.kill(-pid, "SIGKILL");
    } catch {
      try {
        child.kill("SIGKILL");
      } catch {
        /* already gone */
      }
    }
  }
}

async function createCompanyWithAgent() {
  const companyRes = await board.post("/api/companies", {
    data: { name: `Invite Copy Guard ${Date.now()}` },
  });
  if (!companyRes.ok()) {
    throw new Error(`POST /api/companies -> ${companyRes.status()}: ${await companyRes.text()}`);
  }
  const company = (await companyRes.json()) as {
    id: string;
    issuePrefix?: string;
    prefix?: string;
  };
  companyId = company.id;
  companyPrefix = (company.issuePrefix ?? company.prefix) as string;

  const agentRes = await board.post(`/api/companies/${companyId}/agents`, {
    data: {
      name: "Chief of staff",
      role: "ceo",
      adapterType: "process",
      adapterConfig: { command: "true" },
    },
  });
  if (!agentRes.ok()) {
    throw new Error(
      `POST /api/companies/${companyId}/agents -> ${agentRes.status()}: ${await agentRes.text()}`,
    );
  }
}

async function createOneInvitePerRoleAndReadGrants() {
  for (const role of ROLES) {
    const response = await board.post(`/api/companies/${companyId}/invites`, {
      data: { allowedJoinTypes: "human", humanRole: role },
    });
    if (!response.ok()) {
      throw new Error(
        `POST /api/companies/${companyId}/invites (${role}) -> ${response.status()}: ${await response.text()}`,
      );
    }
  }

  const response = await board.get(`/api/companies/${companyId}/invites?limit=50`);
  if (!response.ok()) {
    throw new Error(`${ROLE_GRANTS_READ_ROUTE} -> ${response.status()}: ${await response.text()}`);
  }
  const body = (await response.json()) as {
    invites?: Array<{
      humanRole?: string;
      defaultsPayload?: { human?: { role?: string; grants?: Array<{ permissionKey?: string }> } };
    }>;
  };
  const invites = body.invites ?? [];
  for (const role of ROLES) {
    const invite = invites.find((entry) => entry.humanRole === role);
    expect(invite, `${ROLE_GRANTS_READ_ROUTE}: invite rows include role ${role}`).toBeTruthy();
    const grants = invite?.defaultsPayload?.human?.grants;
    expect(Array.isArray(grants), `${ROLE_GRANTS_READ_ROUTE}: ${role} defaultsPayload.human.grants`).toBe(
      true,
    );
    grantsByRole[role] = new Set(
      (grants ?? [])
        .map((grant) => grant.permissionKey)
        .filter((key): key is string => typeof key === "string"),
    );
  }

  for (const role of ROLES) {
    const reported = Object.fromEntries(
      EXPECTED_GRANTS[role].map((key) => [key, grantsByRole[role].has(key)]),
    );
    expect(reported, `${ROLE_GRANTS_READ_ROUTE}: ${role} grants for the guarded permissions`).toEqual(
      Object.fromEntries(EXPECTED_GRANTS[role].map((key) => [key, true])),
    );
  }
}

async function readRoleRows(page: Page, screenName: string): Promise<Record<Role, RoleRow>> {
  const fieldset = page
    .locator("fieldset")
    .filter({ has: page.locator("legend", { hasText: "Choose a role" }) })
    .first();
  await expect(fieldset, `${screenName}: "Choose a role" fieldset`).toBeVisible({ timeout: 30_000 });

  const rawRows = await fieldset.locator("label").evaluateAll((labels) =>
    labels.map((label) => {
      const content = label.querySelector(":scope > span");
      const parts = content ? Array.from(content.querySelectorAll(":scope > span")) : [];
      const header = parts[0];
      return {
        label: header?.querySelector("span")?.textContent?.trim() ?? "",
        description: parts[1]?.textContent?.replace(/\s+/g, " ").trim() ?? "",
        gets: parts[2]?.textContent?.replace(/\s+/g, " ").trim() ?? "",
      };
    }),
  );

  const rows: Partial<Record<Role, RoleRow>> = {};
  for (const raw of rawRows) {
    const role = raw.label.toLowerCase() as Role;
    if ((ROLES as readonly string[]).includes(role)) {
      rows[role] = { role, description: raw.description, gets: raw.gets };
    }
  }
  expect(Object.keys(rows).sort(), `${screenName}: four role rows`).toEqual([...ROLES].sort());
  for (const role of ROLES) {
    expect(rows[role]?.description, `${screenName}: ${role} description shown`).not.toBe("");
    expect(rows[role]?.gets, `${screenName}: ${role} gets shown`).not.toBe("");
  }
  return rows as Record<Role, RoleRow>;
}

async function readCompanyInviteScreen(page: Page): Promise<ScreenCopy> {
  await page.goto(`/${companyPrefix}/company/settings/members?tab=invites`, {
    waitUntil: "domcontentloaded",
  });
  await expect(page.getByRole("heading", { name: "Organization Members" })).toBeVisible({
    timeout: 45_000,
  });
  await expect(page.locator('fieldset input[name="invite-role"]')).toHaveCount(4);
  return {
    name: "company invite screen",
    rows: await readRoleRows(page, "company invite screen"),
  };
}

async function readInviteLabScreen(page: Page): Promise<ScreenCopy> {
  await page.goto(
    `http://127.0.0.1:${storybookPort}/iframe.html?id=${INVITE_LAB_STORY_ID}&viewMode=story`,
    { waitUntil: "domcontentloaded", timeout: 60_000 },
  );
  await expect(page.getByRole("heading", { name: "Invite and signup UX review surface" })).toBeVisible({
    timeout: 120_000,
  });
  return {
    name: "invite lab page",
    rows: await readRoleRows(page, "invite lab page"),
  };
}

function evaluateScreen(screen: ScreenCopy): Record<Role, string[]> {
  const problems: Record<Role, string[]> = { owner: [], admin: [], operator: [], viewer: [] };
  const adminRow = screen.rows.admin;
  const adminCopy = `${adminRow.description} ${adminRow.gets}`;

  for (const role of ROLES) {
    const row = screen.rows[role];
    const grants = grantsByRole[role];
    const copy = `${row.description} ${row.gets}`;

    if (role === "owner") {
      if (!/Everything in Admin, plus managing members/i.test(row.gets)) {
        problems.owner.push("Owner gets text no longer says everything in Admin plus managing members");
      }
      if (!/Full organization access, including membership management/i.test(row.description)) {
        problems.owner.push("Owner description no longer describes full organization access");
      }
      if (grants.has("agents:create") && !/create agents/i.test(adminCopy)) {
        problems.owner.push("Owner inherits Admin, but Admin copy does not name 'create agents'");
      }
      if (grants.has("users:invite") && !/\binvit/i.test(adminCopy)) {
        problems.owner.push("Owner inherits Admin, but Admin copy does not cover inviting users");
      }
      if (grants.has("joins:approve") && !/approve join requests/i.test(adminCopy)) {
        problems.owner.push("Owner inherits Admin, but Admin copy does not cover approving join requests");
      }
    }

    if (role === "admin") {
      if (grants.has("agents:create") && !/create agents/i.test(copy)) {
        problems.admin.push("Admin copy does not name 'create agents' even though role grants agents:create");
      }
      if (grants.has("users:invite")) {
        if (/\binvit(?:e|es|ing)\b/i.test(row.description)) {
          problems.admin.push("Admin description tells operators Admin is needed to invite people");
        }
        if (/create agents/i.test(row.description)) {
          problems.admin.push("Admin description tells operators Admin is needed to create agents");
        }
      }
      if (grants.has("joins:approve") && !/approv\w*[^.]*join requests?/i.test(row.description)) {
        problems.admin.push("Admin description does not name approving join requests");
      }
    }

    if (role === "operator") {
      if (grants.has("agents:create") && !/create agents/i.test(copy)) {
        problems.operator.push(
          "Operator copy does not name 'create agents' even though role grants agents:create",
        );
      }
      if (grants.has("users:invite")) {
        if (!/\binvit/i.test(row.description)) {
          problems.operator.push("Operator description does not say the operator can invite people");
        }
        if (/\binvit(?:e|es|ing)\b/i.test(adminRow.description)) {
          problems.operator.push("Admin description tells an operator that Admin is needed to invite people");
        }
        if (/create agents/i.test(adminRow.description)) {
          problems.operator.push("Admin description tells an operator that Admin is needed to create agents");
        }
      }
      if (!grants.has("joins:approve") && !/cannot approve join requests/i.test(row.gets)) {
        problems.operator.push("Operator gets text does not say it cannot approve join requests");
      }
    }

    if (role === "viewer") {
      if (grants.has("agents:create") || grants.has("users:invite") || grants.has("joins:approve")) {
        problems.viewer.push("Server unexpectedly grants Viewer a guarded permission");
      }
      if (/create agents/i.test(copy)) {
        problems.viewer.push("Viewer copy claims create agents");
      }
      if (/\binvit(?:e|es|ing)\b/i.test(copy)) {
        problems.viewer.push("Viewer copy claims invite access");
      }
      if (/approve join/i.test(copy)) {
        problems.viewer.push("Viewer copy claims join approval");
      }
      if (!/View-only organization membership/i.test(row.gets)) {
        problems.viewer.push("Viewer gets text is not view-only organization membership");
      }
    }
  }

  return problems;
}

test.beforeAll(async () => {
  board = await pwRequest.newContext({ baseURL: BASE_URL });
  await createCompanyWithAgent();
  await createOneInvitePerRoleAndReadGrants();
  await startStorybook();
});

test.afterAll(async () => {
  await stopStorybook();
  if (companyId) {
    await board.delete(`/api/companies/${companyId}`).catch(() => {});
  }
  await board.dispose();
});

test("invite role descriptions and gets text match each role's server grants on both screens", async ({
  page,
}) => {
  await page.setViewportSize({ width: 1440, height: 1200 });

  const screens = [await readCompanyInviteScreen(page), await readInviteLabScreen(page)];
  const problemsByScreen = screens.map((screen) => ({ screen: screen.name, problems: evaluateScreen(screen) }));

  const observations = {
    grantsReadRoute: ROLE_GRANTS_READ_ROUTE,
    grants: Object.fromEntries(
      ROLES.map((role) => [
        role,
        {
          "agents:create": grantsByRole[role].has("agents:create"),
          "users:invite": grantsByRole[role].has("users:invite"),
          "joins:approve": grantsByRole[role].has("joins:approve"),
        },
      ]),
    ),
    screens: screens.map((screen) => ({ name: screen.name, rows: screen.rows })),
    problems: problemsByScreen,
  };
  await test.info().attach("invite-role-copy-observations.json", {
    contentType: "application/json",
    body: Buffer.from(JSON.stringify(observations, null, 2)),
  });

  // Viewer does not hold any of the three grants on the server, so its row is
  // a control that must stay green on both the base copy and the fixed copy.
  const viewerProblems = problemsByScreen.flatMap(({ screen, problems }) =>
    problems.viewer.map((problem) => `${screen}: ${problem}`),
  );
  console.log(
    `VIEWER CONTROL ${viewerProblems.length === 0 ? "PASSED" : "FAILED"} on invite screen and invite lab page ` +
      `(${viewerProblems.length} problem${viewerProblems.length === 1 ? "" : "s"})`,
  );
  expect(viewerProblems, "Viewer row must remain a passing control on both screens").toEqual([]);

  const roleProblems = problemsByScreen.flatMap(({ screen, problems }) =>
    ROLES.filter((role) => role !== "viewer").flatMap((role) =>
      problems[role].map((problem) => `${screen}: ${role}: ${problem}`),
    ),
  );
  expect(
    roleProblems,
    `Role copy must agree with ${ROLE_GRANTS_READ_ROUTE}:\n${roleProblems.join("\n")}`,
  ).toEqual([]);
});
