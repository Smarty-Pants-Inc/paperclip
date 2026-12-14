import { generateKeyPairSync } from "node:crypto";
import { expect, test } from "@playwright/test";
import {
  OPEN_STATES, api, assessment, bootStack, finding, fixture, githubLog, isReadOnlyRequest, isReturnMint, returnRows, reviewCase, setReturn, until,
  type Case, type Stack,
} from "./harness";

// Narrow access: the review return reaches GitHub only through one read-only,
// single-repository token, sends each request once, and stops before any
// request whose authority changed.
//
// Read from the fixture's request log (each entry carries the permissions
// minted for its token) and the database. Bounded to the return's own read:
// from the return row's creation (the processed commit; publication is done)
// to its last GitHub request. The writer's later run is outside that window.
// The re-enable-while-parked case lives in a9-authority-ends.

const READ_ONLY = { metadata: "read", pull_requests: "read", checks: "read" };
const WIDER = { metadata: "read", pull_requests: "write", checks: "write", contents: "write" };
const sameScope = (a: unknown, b: Record<string, string>) =>
  JSON.stringify(Object.entries((a as Record<string, string>) ?? {}).sort()) === JSON.stringify(Object.entries(b).sort());
const PAST_ADMISSION = ["admitted", "sealed", "delivered_full", "delivered_partial", "notice_only"];
const failing = (head: string) => assessment(head, { score: 2, complete: true, findings: [finding("a12")] });

test.describe.serial("narrow access of the review-return read", () => {
  let stack: Stack;
  let REPO: any;
  const pullPath = (c: Case) => `/repos/${REPO.full_name}/pulls/${c.pr}`;
  const row = async (c: Case) => (await returnRows(stack, c.reviewId))[0];
  const reached = (c: Case, states: string[], ms = 120_000) =>
    until(`return ${c.pr} in ${states.join("|")}`, async () => {
      const r = await row(c);
      return r && states.includes(r.result?.state) ? r : null;
    }, ms);
  const ended = (c: Case) => until(`return ${c.pr} ended`, async () => {
    const r = await row(c);
    return r?.result?.final === true ? r : null;
  });
  const traffic = async (c: Case) => {
    const entries = await githubLog(c.requestMark);
    return { entries, mints: entries.filter(isReturnMint), used: entries.filter(isReadOnlyRequest) };
  };
  const checkId = async (c: Case) => (await stack.db`select check_id from chat_github_reviews where id = ${c.reviewId}`)[0].check_id as string;

  test.beforeAll(async () => {
    stack = await bootStack("narrow-access");
    REPO = (await fixture<any>("/state")).repo;
    await setReturn(stack, true);
  });

  test("one read-only mint, then exactly the check-run GET and the pull GET with its token; no key, only the mint secrets", async () => {
    const c = await reviewCase(stack, { label: "allowlist", nativeWriter: true, assess: failing });
    const r = await reached(c, [...PAST_ADMISSION, ...OPEN_STATES.filter((s) => s !== "received" && s !== "parked")]);
    expect(PAST_ADMISSION).toContain(r.result.state);
    const { mints, used } = await traffic(c);
    expect(mints, "read-only mints").toHaveLength(1);
    expect(mints[0].requestBody.repository_ids).toEqual([REPO.id]);
    expect(sameScope(mints[0].granted?.permissions, READ_ONLY), "granted = requested").toBe(true);
    expect(mints[0].granted?.repository_selection).toBe("selected");
    expect((mints[0].granted?.repositories ?? []).map((x: any) => x?.id ?? x)).toEqual([REPO.id]);
    expect(used.map((e: any) => `${e.method} ${e.path} ${e.status}`), "every request with a read-only token, in order").toEqual([
      `GET /repos/${REPO.full_name}/check-runs/${await checkId(c)} 200`,
      `GET ${pullPath(c)} 200`,
    ]);
    // The read's own window: from the return row to its last GitHub request.
    const from = r.created_at;
    const to = new Date(used.at(-1).at);
    const [keys] = await stack.db`select
      (select count(*)::int from agent_api_keys where created_at between ${from} and ${to}) as agent_keys,
      (select count(*)::int from board_api_keys where created_at between ${from} and ${to}) as board_keys,
      (select count(*)::int from agent_identity_keys where created_at between ${from} and ${to}) as identity_keys`;
    expect(keys, "no key created by the read").toEqual({ agent_keys: 0, board_keys: 0, identity_keys: 0 });
    const reads = await stack.db`select distinct config_path from secret_access_events
      where company_id = ${stack.companyId} and created_at between ${from} and ${to} order by config_path`;
    expect(reads.map((x: any) => x.config_path), "secret reads: the three mint secrets only")
      .toEqual(["credentials.appId", "credentials.installationId", "credentials.privateKey"]);
  });

  test("a wider grant from GitHub is dropped unused", async () => {
    // Matched on the requested permissions, so only the return's read-only mint gets it.
    const { ids: [rule] } = await fixture<{ ids: string[] }>("/script", { rules: [{ method: "POST", pathRegex: "/access_tokens$",
      bodyPermissions: READ_ONLY, grant: { permissions: WIDER, repository_selection: "all", repositories: [REPO.id, 999] } }] });
    const c = await reviewCase(stack, { label: "wider-grant", nativeWriter: true, assess: failing });
    await ended(c);
    const { entries } = await traffic(c);
    const scripted = entries.find((e: any) => e.ruleId === rule);
    expect(sameScope(scripted?.requestBody?.permissions, READ_ONLY), "the wider grant answered the return's mint").toBe(true);
    expect(entries.filter((e: any) => e.seq > scripted.seq && sameScope(e.tokenGrant, WIDER)), "requests with the wider token").toHaveLength(0);
  });

  test("a 401 on the check-run GET gets no remint and no pull GET in that attempt", async () => {
    await fixture("/script", { rules: [{ method: "GET", pathRegex: `^/repos/${REPO.full_name}/check-runs/\\d+$`, tokenPermissions: READ_ONLY,
      status: 401, body: { message: "Bad credentials" } }] });
    const c = await reviewCase(stack, { label: "401", nativeWriter: true, assess: failing });
    await until("read-only check-run GET answered 401", async () => (await traffic(c)).used.find((e: any) => e.status === 401));
    await reached(c, ["parked", "connection_changed", "delivery_failed", ...PAST_ADMISSION], 60_000).catch(() => null);
    const { mints, used } = await traffic(c);
    const refused = used.find((e: any) => e.status === 401);
    const nextMint = mints.find((m: any) => m.seq > refused.seq);
    expect(mints.filter((m: any) => m.seq < refused.seq), "one mint before the 401").toHaveLength(1);
    expect(used.filter((e: any) => e.seq > refused.seq && (!nextMint || e.seq < nextMint.seq)).map((e: any) => e.path),
      "no request after the 401 before a new attempt's mint").toEqual([]);
  });

  test("a mint secret rotated between the two GETs: the pull GET is never sent", async () => {
    // Hold the return's CHECK-RUN GET. The fence before the pull GET runs
    // before that request is sent, so a hold on the pull GET would come too late.
    const { ids: [hold] } = await fixture<{ ids: string[] }>("/script", { rules: [{ method: "GET",
      pathRegex: `^/repos/${REPO.full_name}/check-runs/\\d+$`, tokenPermissions: READ_ONLY, hold: true }] });
    const c = await reviewCase(stack, { label: "rotation", nativeWriter: true, assess: failing, settle: false });
    await until("check-run GET held", async () => ((await fixture<any>("/state")).heldWaiting?.[hold] ?? 0) >= 1);
    const privateKey = generateKeyPairSync("rsa", { modulusLength: 2048 }).privateKey.export({ type: "pkcs8", format: "pem" }).toString();
    await api(`/chat-endpoints/${stack.endpointId}/setup`, { action: "reconnect", credentials: { appId: String(stack.k.APP_ID), privateKey } });
    await fixture("/release", { id: hold });
    const r = await ended(c);
    expect(["connection_changed", "disabled"], `ended as ${r.result.state}`).toContain(r.result.state);
    const { used } = await traffic(c);
    expect(used.filter((e: any) => e.path === pullPath(c)), "read-only pull GETs").toHaveLength(0);
  });
});
