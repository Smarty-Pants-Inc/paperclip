// Fork: a pull request proposal goes through several states, and the run's own record named only the last one. An error or an
// interruption on the way was gone once the call was replayed and done. The record keeps each step with its time. Real
// PostgreSQL, a real git checkout, the real tool authority and a real stored credential; GitHub's answers come from the
// authority's own publisher, reconciler and label edge.
import { execFileSync } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import { authUsers, createDb, heartbeatRuns, issues, projects, projectWorkspaces } from "@paperclipai/db";
import { githubCredentialsFixture } from "../../__tests__/helpers/github-credentials-fixture.js";
import { describeEmbeddedPostgres } from "../../__tests__/helpers/native-restart.js";
import { startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { secretService } from "../secrets.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import { ensureLowTrustPullRequestLabel, findExistingLowTrustDraftPullRequest, PROPOSE_PULL_REQUEST } from "./propose-pull-request-tool.js";

type Edges = Pick<ConstructorParameters<typeof PaperclipRunnerToolAuthority>[1], "publishDraftPullRequest" | "reconcileDraftPullRequest" | "applyDraftPullRequestLabel">;

type Receipt = { state: string; error?: string; result?: unknown; steps?: { state: string; at: string; error?: string }[] };

describeEmbeddedPostgres("the record of a pull request proposal", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>, workspace: string;
  const fixture = githubCredentialsFixture(() => db);
  const masterKey = process.env.PAPERCLIP_SECRETS_MASTER_KEY;

  beforeAll(async () => {
    process.env.PAPERCLIP_SECRETS_MASTER_KEY = randomBytes(32).toString("hex");
    temporary = await startRecoveryPostgres("proposed-pr-steps-");
    db = createDb(temporary.connectionString);
    workspace = await mkdtemp(path.join(tmpdir(), "proposed-pr-steps-"));
    const git = (...args: string[]) => execFileSync("git", ["-c", "user.name=Test", "-c", "user.email=test@example.invalid", ...args], { cwd: workspace });
    git("init", "-q", "-b", "main");
    await writeFile(path.join(workspace, "answer.ts"), "export const answer = 41;\n");
    git("add", ".");
    git("commit", "-q", "-m", "first");
    await writeFile(path.join(workspace, "answer.ts"), "export const answer = 42;\n");
  });
  afterAll(async () => {
    if (masterKey === undefined) delete process.env.PAPERCLIP_SECRETS_MASTER_KEY; else process.env.PAPERCLIP_SECRETS_MASTER_KEY = masterKey;
    await db?.$client.end();
    await temporary?.cleanup();
    if (workspace) await rm(workspace, { recursive: true, force: true });
  });

  /** One call of a running task, made again as often as it is asked: each time by a new authority, as after a restart. */
  async function oneCall() {
    const binding = await fixture.seed();
    await db.insert(authUsers).values({ id: "A", name: "A", email: "a@example.invalid", emailVerified: true, createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    const { secretId } = await fixture.grant(binding, "A", true);
    await secretService(db).rotate(secretId, { value: "made-up-credential" });
    const projectId = randomUUID(), callId = randomUUID();
    await db.insert(projects).values({ id: projectId, companyId: binding.companyId, name: "Widget", status: "in_progress" });
    await db.insert(projectWorkspaces).values({ companyId: binding.companyId, projectId, name: "widget",
      repoUrl: "https://github.com/acme/widget.git", defaultRef: "main", isPrimary: true });
    await db.update(issues).set({ projectId, status: "in_progress", assigneeAgentId: binding.agentId, checkoutRunId: binding.runId, executionRunId: binding.runId })
      .where(eq(issues.id, binding.issueId));
    await db.update(heartbeatRuns).set({ nativeIssueId: binding.issueId, runtimeMode: "native", contextSnapshot: { issueId: binding.issueId, projectId } })
      .where(eq(heartbeatRuns.id, binding.runId));
    const call = (edges: Edges, args: { title?: string; baseBranch?: string } = {}) => new PaperclipRunnerToolAuthority(db, { ...binding, workspaceRoot: workspace, executionTargetKind: "local", ...edges })
      .execute({ callId, tool: PROPOSE_PULL_REQUEST, arguments: { title: "Correct the answer", body: "The answer is 42.", branchSlug: "correct-answer", ...args } });
    const record = async () => {
      const [run] = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, binding.runId));
      const [receipt, ...more] = Object.values(run!.result!.proposePullRequestReceipts as Record<string, Receipt>);
      expect(more).toEqual([]);
      return receipt!;
    };
    return { call, record };
  }
  const pull = (labelApplied: boolean) => ({ number: 7, url: "https://github.com/acme/widget/pull/7", draft: true as const, labelApplied, commitSha: "a".repeat(40) });

  it("keeps the label that failed once the label is there", async () => {
    const { call, record } = await oneCall();
    await expect(call({ publishDraftPullRequest: async ({ branchName, baseBranch }) => ({ ...pull(false), headRef: branchName, baseRef: baseBranch }) }))
      .rejects.toThrow("label failed");
    const before = await record();
    await expect(call({ applyDraftPullRequestLabel: async () => true })).resolves.toMatchObject({ outcome: "proposed" });
    const after = await record();
    expect(after.state).toBe("completed");
    expect(JSON.stringify(after), "the error on the way").toContain("Failed to apply required low-trust-proposed label.");
    expect(after.steps?.map(step => step.state)).toEqual(["started", "uncertain", "published", "published", "published", "completed"]);
    expect(after.steps!.slice(0, -1), "what was recorded before is still there").toEqual(before.steps);
    const times = after.steps!.map(step => Date.parse(step.at));
    expect(times).toEqual([...times].sort((a, b) => a - b));
  });

  it("keeps the interruption once the pull request is found", async () => {
    const { call, record } = await oneCall();
    await expect(call({ publishDraftPullRequest: async () => { throw new Error("socket hang up"); } })).rejects.toThrow("socket hang up");
    await expect(call({ reconcileDraftPullRequest: async ({ branchName, baseBranch }) => ({ ...pull(true), headRef: branchName, baseRef: baseBranch }) }))
      .resolves.toMatchObject({ outcome: "proposed" });
    const { state, steps, ...rest } = await record();
    expect(state).toBe("completed");
    expect(JSON.stringify([steps, rest]), "the interruption").toContain("socket hang up");
    expect(steps?.map(({ at: _, ...step }) => step)).toEqual([{ state: "started" }, { state: "uncertain" }, { state: "uncertain", error: "socket hang up" },
      { state: "published" }, { state: "completed" }]);
  });

  it("keeps each lookup that failed or found nothing, and the last one's answer", async () => {
    const { call, record } = await oneCall();
    await expect(call({ publishDraftPullRequest: async () => { throw new Error("socket hang up"); } })).rejects.toThrow("socket hang up");
    await expect(call({ reconcileDraftPullRequest: async () => { throw new Error("lookup unavailable"); } })).rejects.toThrow("lookup unavailable");
    expect(await record(), "a lookup that failed leaves the proposal open").toMatchObject({ state: "uncertain", payload: { repoFullName: "acme/widget" } });
    await expect(call({ reconcileDraftPullRequest: async () => null })).rejects.toThrow("could not be reconciled yet");
    await expect(call({ reconcileDraftPullRequest: async ({ branchName, baseBranch }) => ({ ...pull(true), headRef: branchName, baseRef: baseBranch }) }))
      .resolves.toMatchObject({ outcome: "proposed" });
    const { state, steps } = await record();
    expect(state).toBe("completed");
    expect(steps?.map(({ at: _, ...step }) => step)).toEqual([{ state: "started" }, { state: "uncertain" }, { state: "uncertain", error: "socket hang up" },
      { state: "uncertain", error: "lookup unavailable" }, { state: "uncertain", error: "No pull request was found for this proposal." },
      { state: "published" }, { state: "completed" }]);
    expect(steps!.every(step => Date.parse(step.at) > 0)).toBe(true);
  });

  it("keeps the saving that failed, once", async () => {
    const { call, record } = await oneCall();
    await expect(call({ publishDraftPullRequest: async ({ branchName, baseBranch }) => ({ ...pull(false), headRef: branchName, baseRef: baseBranch }) }))
      .rejects.toThrow("label failed");
    const before = (await record()).steps!.length;
    // The database refuses to register the pull request on the task.
    await db.execute(sql`create function refuse_registration() returns trigger language plpgsql as $$ begin raise exception 'refused'; end $$`);
    await db.execute(sql`create trigger refuse_registration before insert or update on issue_work_products for each row execute function refuse_registration()`);
    try {
      await expect(call({ applyDraftPullRequestLabel: async () => true })).rejects.toThrow();
      const failed = await record();
      expect(failed.state).toBe("published");
      expect(failed.steps!.slice(before).map(({ at: _, ...step }) => step), "the code, not the statement with its values")
        .toEqual([{ state: "published", error: "Database query failed (P0001)" }]);
    } finally {
      await db.execute(sql`drop function refuse_registration() cascade`);
    }
    await expect(call({ applyDraftPullRequestLabel: async () => true })).resolves.toMatchObject({ outcome: "proposed" });
    expect((await record()).state).toBe("completed");
  });

  // The database refuses to save that the pull request was found, or that the proposal is done.
  it.each([["published", "uncertain"], ["completed", "published"]])("keeps the writing of %s that failed", async (refused, stays) => {
    const { call, record } = await oneCall();
    const found: Edges = { reconcileDraftPullRequest: async ({ branchName, baseBranch }) => ({ ...pull(true), headRef: branchName, baseRef: baseBranch }) };
    await expect(call({ publishDraftPullRequest: async () => { throw new Error("socket hang up"); } })).rejects.toThrow("socket hang up");
    const has = (row: "old" | "new") => `jsonb_path_exists(${row}.result_json, '$.proposePullRequestReceipts.*.state ? (@ == "${refused}")')`;
    await db.execute(sql`create function refuse_receipt() returns trigger language plpgsql as $$ begin raise exception 'refused'; end $$`);
    await db.execute(sql.raw(`create trigger refuse_receipt before update on heartbeat_runs for each row when (${has("new")} and not ${has("old")}) execute function refuse_receipt()`));
    try {
      await expect(call(found)).rejects.toThrow();
      const { state, steps } = await record();
      expect(state).toBe(stays);
      expect(steps!.at(-1)).toEqual({ state: stays, at: expect.any(String), error: "Database query failed (P0001)" });
    } finally {
      await db.execute(sql`drop function refuse_receipt() cascade`);
    }
    await expect(call(found)).resolves.toMatchObject({ outcome: "proposed" });
    const { state, steps } = await record();
    expect(state).toBe("completed");
    expect(steps!.filter(step => step.error).map(step => step.error)).toEqual(["socket hang up", "Database query failed (P0001)"]);
  });

  it("does not take back a result when a slower label try of the same call fails after it", async () => {
    const { call, record } = await oneCall();
    await expect(call({ publishDraftPullRequest: async ({ branchName, baseBranch }) => ({ ...pull(false), headRef: branchName, baseRef: baseBranch }) }))
      .rejects.toThrow("label failed");
    let asked!: () => void, answer!: () => void;
    const slowAsked = new Promise<void>(resolve => { asked = resolve; }), slowAnswer = new Promise<void>(resolve => { answer = resolve; });
    const slowFailed = expect(call({ applyDraftPullRequestLabel: async () => { asked(); await slowAnswer; return false; } })).rejects.toThrow("label failed");
    await slowAsked;
    const labelled = await call({ applyDraftPullRequestLabel: async () => true });
    answer();
    await slowFailed;
    expect(await record()).toMatchObject({ state: "completed", result: labelled });
    expect((await record()).steps!.at(-1)).toMatchObject({ state: "published", error: "Failed to apply required low-trust-proposed label." });
  });

  it("does not take back a result when a slower lookup of the same call fails after it", async () => {
    const { call, record } = await oneCall();
    await expect(call({ publishDraftPullRequest: async () => { throw new Error("socket hang up"); } })).rejects.toThrow("socket hang up");
    let asked!: () => void, answer!: () => void;
    const slowAsked = new Promise<void>(resolve => { asked = resolve; }), slowAnswer = new Promise<void>(resolve => { answer = resolve; });
    const slow = call({ reconcileDraftPullRequest: async () => { asked(); await slowAnswer; throw new Error("lookup unavailable"); } });
    const slowFailed = expect(slow).rejects.toThrow("lookup unavailable");
    await slowAsked;
    const found = await call({ reconcileDraftPullRequest: async ({ branchName, baseBranch }) => ({ ...pull(true), headRef: branchName, baseRef: baseBranch }) });
    answer();
    await slowFailed;
    expect(await record()).toMatchObject({ state: "completed", result: found });
    expect((await record()).steps!.at(-1)).toMatchObject({ state: "uncertain", error: "lookup unavailable" });
  });

  const labelError = "Failed to apply required low-trust-proposed label.";
  const missing = "No pull request was found for this proposal.";
  const refused = "Database query failed (P0042)";
  const publish = (labelApplied: boolean): Edges => ({
    publishDraftPullRequest: async ({ branchName, baseBranch }) => ({ ...pull(labelApplied), headRef: branchName, baseRef: baseBranch }),
  });
  const interrupted: Edges = { publishDraftPullRequest: async () => { throw new Error("socket hang up"); } };
  const labelled: Edges = { applyDraftPullRequestLabel: async () => true };
  const errors = (receipt: Receipt) =>
    receipt.steps?.flatMap(step => step.error ? [step.error] : []);

  // Sequence increments survive rollback. Refuse just the selected write, not the record of its failure.
  async function refuseOnce(
    target: "started" | "uncertain" | "published" | "completed" | "failed" | "registration",
    attempt: () => Promise<unknown>,
    expectedError?: string,
  ) {
    await db.execute(sql`create sequence receipt_writes`);
    await db.execute(sql`create function refuse_once() returns trigger language plpgsql as $$
      begin
        if nextval('receipt_writes') = 1 then raise exception 'refused' using errcode = 'P0042'; end if;
        return new;
      end $$`);
    try {
      if (target === "registration") {
        await db.execute(sql`create trigger refuse_once before insert on issue_work_products for each row execute function refuse_once()`);
      } else {
        await db.execute(sql.raw(`create trigger refuse_once before update on heartbeat_runs for each row
          when (new.result_json -> 'proposePullRequestReceipts' is distinct from old.result_json -> 'proposePullRequestReceipts'
            and jsonb_path_exists(new.result_json, '$.proposePullRequestReceipts.*.state ? (@ == "${target}")'))
          execute function refuse_once()`));
      }
      await expect(attempt()).rejects.toThrow(expectedError);
      expect((await db.execute(sql`select is_called from receipt_writes`))[0]?.is_called).toBe(true);
    } finally {
      await db.execute(sql`drop function refuse_once() cascade`);
      await db.execute(sql`drop sequence receipt_writes`);
    }
  }

  it.each([1, 2])("counts failed label posts starting inside the lookup (failures: %i)", async (failures) => {
    const { call, record } = await oneCall();
    await expect(call(interrupted)).rejects.toThrow("socket hang up");
    const requests: string[] = [];
    let posts = 0;
    const fetchImpl = async (url: string, init?: RequestInit) => {
      const { pathname, searchParams } = new URL(url);
      requests.push(`${init?.method ?? "GET"} ${pathname}`);
      if (pathname.endsWith("/pulls")) {
        const branch = searchParams.get("head")!.split(":")[1]!;
        return Response.json([{ number: 7, html_url: pull(false).url, draft: true, head: { ref: branch }, base: { ref: "main" }, labels: [] }]);
      }
      return Response.json([], { status: ++posts <= failures ? 503 : 200 });
    };
    const edges: Edges = {
      reconcileDraftPullRequest: input => findExistingLowTrustDraftPullRequest({ ...input, fetchImpl }),
      applyDraftPullRequestLabel: input => ensureLowTrustPullRequestLabel({ ...input, fetchImpl }),
    };
    if (failures === 2) await expect(call(edges)).rejects.toThrow("label failed");
    await expect(call(edges)).resolves.toMatchObject({ outcome: "proposed" });
    expect(requests).toEqual(["GET /repos/acme/widget/pulls", ...Array(failures + 1).fill("POST /repos/acme/widget/issues/7/labels")]);
    expect(errors(await record())).toEqual(["socket hang up", ...Array(failures).fill(labelError)]);
  });

  it("records a first label failure once, not again when telling the caller", async () => {
    const { call, record } = await oneCall();
    await expect(call(publish(false))).rejects.toThrow("label failed");
    expect(errors(await record())).toEqual([labelError]);
    await expect(call(labelled)).resolves.toMatchObject({ outcome: "proposed" });
    expect(errors(await record())).toEqual([labelError]);
  });

  it("keeps both the failed label retry and the refused write about it", async () => {
    const { call, record } = await oneCall();
    await expect(call(publish(false))).rejects.toThrow("label failed");
    await refuseOnce("published", () => call({ applyDraftPullRequestLabel: async () => false }));
    expect((await record()).state).toBe("published");
    await expect(call(labelled)).resolves.toMatchObject({ outcome: "proposed" });
    expect(errors(await record())).toEqual([labelError, labelError, refused]);
  });

  it.each(["empty", "failed"])("keeps the %s lookup and the refused write about it", async (kind) => {
    const { call, record } = await oneCall();
    await expect(call(interrupted)).rejects.toThrow("socket hang up");
    await refuseOnce("uncertain", () => call({ reconcileDraftPullRequest: async () => {
      if (kind === "failed") throw new Error("lookup unavailable");
      return null;
    } }), kind === "empty" ? "could not be reconciled yet" : "lookup unavailable");
    expect((await record()).state).toBe("uncertain");
    await expect(call({ reconcileDraftPullRequest: async ({ branchName, baseBranch }) =>
      ({ ...pull(true), headRef: branchName, baseRef: baseBranch }) })).resolves.toMatchObject({ outcome: "proposed" });
    expect(errors(await record())).toEqual(["socket hang up", kind === "empty" ? missing : "lookup unavailable", refused]);
  });

  it.each(["published", "registration", "completed"] as const)("keeps only the database code on first %s failure", async (target) => {
    const { call, record } = await oneCall();
    await refuseOnce(target, () => call(publish(true)));
    const receipt = await record();
    expect.soft(errors(receipt)).toEqual([refused]);
    expect(receipt.error === refused, "the receipt itself must not keep a statement or its values").toBe(true);
    const retry: Edges = {
      publishDraftPullRequest: async () => { throw new Error("duplicate publication"); },
      reconcileDraftPullRequest: async ({ branchName, baseBranch }) => ({ ...pull(true), headRef: branchName, baseRef: baseBranch }),
    };
    const result = await call(retry);
    expect(await record()).toMatchObject({ state: "completed", result });
    expect(errors(await record())).toEqual([refused]);
  });

  it("keeps the label failure even when the first registration also fails", async () => {
    const { call, record } = await oneCall();
    await refuseOnce("registration", () => call(publish(false)));
    await expect(call(labelled)).resolves.toMatchObject({ outcome: "proposed" });
    expect(errors(await record())).toEqual([labelError, refused]);
  });

  it.each(["started", "uncertain"] as const)("can reclaim a refused first %s write exactly once before publication", async (target) => {
    const { call, record } = await oneCall();
    let publications = 0;
    const edges: Edges = {
      publishDraftPullRequest: async input => {
        publications++;
        return publish(true).publishDraftPullRequest!(input);
      },
      reconcileDraftPullRequest: async () => null,
    };
    await refuseOnce(target, () => call(edges));
    expect(publications).toBe(0);
    await expect(call(edges, { title: "Different proposal" })).rejects.toThrow("different pull request proposal");
    const retries = await Promise.allSettled([call(edges), call(edges), call(edges)]);
    expect(retries.some(retry => retry.status === "fulfilled")).toBe(true);
    const saved = await record();
    expect(saved.state).toBe("completed");
    expect(errors(saved)?.filter(error => error === refused)).toEqual([refused]);
    await expect(call(edges)).resolves.toEqual(saved.result);
    expect(publications).toBe(1);
  });

  it("keeps a pre-publication rejection even if writing failed is refused", async () => {
    const { call, record } = await oneCall();
    const invalid = () => call(publish(true), { baseBranch: "../invalid" });
    await refuseOnce("failed", invalid);
    const saved = await record();
    expect(saved.state).toBe("failed");
    expect(errors(saved)).toEqual(["Invalid baseBranch name.", refused]);
    await expect(invalid()).rejects.toThrow("Invalid baseBranch name.");
  });

  it("redacts credentials in both the receipt and the history before bounding diagnostics", async () => {
    const { call, record } = await oneCall();
    const diagnostic = "lookup unavailable: Authorization: Bearer synthetic-value-for-test-only";
    const fail = async (): Promise<never> => { throw new Error(diagnostic); };
    await expect(call({ publishDraftPullRequest: fail })).rejects.toThrow("lookup unavailable");
    await expect(call({ reconcileDraftPullRequest: fail })).rejects.toThrow("lookup unavailable");
    const saved = await record();
    expect(JSON.stringify(saved).includes("synthetic-value-for-test-only"), "the synthetic authorization value was retained").toBe(false);
    expect(errors(saved)).toEqual([expect.stringContaining("lookup unavailable"), expect.stringContaining("lookup unavailable")]);
  });
});
