import { expect, test } from "@playwright/test";
import { api, bootStack, fixture, type Stack } from "./harness";

// Repository authority revision: it changes whenever what a read-only
// review-return token may reach changes, and only then.
//
// Every change goes through the product's own routes: one repository's
// selection, toggle-all, and the repository refresh (inventory from the
// fixture's installation). `authority_revision` is server-only, so it is read
// back from the database. The last case writes the column directly to show it
// can be neither lowered nor raised.
//
// On a build with the column and no trigger, the first case fails: the
// revision stays 0.

type Row = { revision: number; enabled: boolean; availability: string };

test.describe.serial("authority revision of a repository", () => {
  let stack: Stack;
  let A: string;
  let B: string;
  let resourceA: string;
  let REPO: any;
  let REPO_B: any;
  let REPO_A_RENAMED: any;

  const rev = async (): Promise<Record<string, Row>> => Object.fromEntries((await stack.db`select metadata->>'providerRepositoryId' as repo,
      availability, enabled, authority_revision::int as revision from chat_endpoint_resources where endpoint_id = ${stack.endpointId}`)
    .map((row: any) => [row.repo, { revision: row.revision, enabled: row.enabled, availability: row.availability }]));
  const select = (id: string, enabled: boolean) =>
    api(`/chat-endpoints/${stack.endpointId}/resources`, { resources: [{ id, enabled }] }, "PUT");
  const toggleAll = (enabled: boolean) => api(`/chat-endpoints/${stack.endpointId}/github/repositories/access`, { enabled }, "PUT");
  /** The installation's repository list for the next inventory read (page 1; later pages fall back to empty). */
  const refreshWith = async (repositories: unknown[]) => {
    await fixture("/script", { rules: [{ method: "GET", path: "/installation/repositories", status: 200,
      body: { total_count: repositories.length, repositories } }] });
    await api(`/chat-endpoints/${stack.endpointId}/github/repositories/refresh`, {});
  };

  test.beforeAll(async () => {
    stack = await bootStack("revision");
    REPO = (await fixture<any>("/state")).repo;
    A = String(REPO.id);
    REPO_B = { ...REPO, id: REPO.id + 1, name: "lib", full_name: `${REPO.owner.login}/lib`, html_url: `https://github.com/${REPO.owner.login}/lib` };
    B = String(REPO_B.id);
    REPO_A_RENAMED = { ...REPO, name: "app-renamed", full_name: `${REPO.owner.login}/app-renamed`, html_url: `https://github.com/${REPO.owner.login}/app-renamed` };
    resourceA = (await stack.db`select id from chat_endpoint_resources where endpoint_id = ${stack.endpointId}
      and metadata->>'providerRepositoryId' = ${A}`)[0].id;
  });

  test("one repository: disable then re-enable is +2; a same-value write is +0", async () => {
    const start = (await rev())[A];
    // bootStack enabled every repository through this same route, from off.
    expect(start.enabled).toBe(true);
    expect(start.revision, "enabling from off moved the revision").toBeGreaterThanOrEqual(1);
    await select(resourceA, false);
    expect((await rev())[A].revision).toBe(start.revision + 1);
    await select(resourceA, true);
    expect((await rev())[A].revision).toBe(start.revision + 2);
    await select(resourceA, true);
    expect((await rev())[A].revision, "same-value write").toBe(start.revision + 2);
  });

  test("refresh: an unchanged repository is +0; a new one starts at 0", async () => {
    const before = (await rev())[A].revision;
    await refreshWith([REPO, REPO_B]);
    const now = await rev();
    expect(now[A].revision).toBe(before);
    expect(now[B]?.revision).toBe(0);
  });

  test("toggle all: only rows whose enabled value changes move", async () => {
    const before = await rev();
    await toggleAll(false);
    const off = await rev();
    expect(off[A].revision).toBe(before[A].revision + 1);
    expect(off[B].revision).toBe(before[B].revision + (before[B].enabled ? 1 : 0));
    await toggleAll(true);
    const on = await rev();
    expect(on[A].revision).toBe(off[A].revision + 1);
    expect(on[B].revision).toBe(off[B].revision + 1);
  });

  test("a repository leaving the installation moves its revision; the other is untouched", async () => {
    const before = await rev();
    await refreshWith([REPO]);
    const now = await rev();
    expect(now[B].availability).not.toBe("available");
    expect(now[B].revision).toBeGreaterThan(before[B].revision);
    expect(now[A].revision).toBe(before[A].revision);
  });

  test("a rename (same repository id) moves the revision", async () => {
    const before = (await rev())[A].revision;
    await refreshWith([REPO_A_RENAMED]);
    expect((await rev())[A].revision).toBeGreaterThan(before);
  });

  test("a direct write can neither lower nor raise it", async () => {
    const before = (await rev())[A].revision;
    await stack.db`update chat_endpoint_resources set authority_revision = 0 where id = ${resourceA}`;
    expect((await rev())[A].revision).toBe(before);
    await stack.db`update chat_endpoint_resources set authority_revision = authority_revision + 100 where id = ${resourceA}`;
    expect((await rev())[A].revision).toBe(before);
  });
});
