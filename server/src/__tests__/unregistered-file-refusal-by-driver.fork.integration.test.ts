import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { nativeCompletionFeedback } from "../services/native-runtime/native-completion-feedback.js";
import { startRecoveryPostgres } from "./helpers/recovery-postgres.js";

// Fork. Against a real PostgreSQL. The driver of a run is read from its stored row: a Cursor Cloud run needs an outside
// service, so it cannot be started here. The call with a workspace path is for drivers whose tool takes such a path. It
// names no more of the reference than a plain file name, because the provider reads it.
describe("the refusal of an unregistered file, by the run's driver (fork)", () => {
  let postgres: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => { postgres = await startRecoveryPostgres("unregistered-file-refusal-"); db = createDb(postgres.connectionString); }, 120_000);
  afterAll(async () => { await postgres?.cleanup(); });

  async function refusal(driverKind: string, ref = "out/march.csv"): Promise<string> {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    const issuePrefix = `R${companyId.slice(0, 6).toUpperCase()}`;
    await db.insert(companies).values({ id: companyId, name: "Made-up company", issuePrefix });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", status: "active" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, status: "running", runtimeMode: "native", driverKind,
      contextSnapshot: { issueId } });
    await db.insert(issues).values({ id: issueId, companyId, identifier: `${issuePrefix}-1`, title: "Export the March total as a CSV file",
      status: "in_progress", assigneeAgentId: agentId, executionRunId: runId });
    return await nativeCompletionFeedback(db, runId, { schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Ready.",
      completionClaim: { contractRevision: "test", objectiveSatisfied: true, criteria: [], remainingWork: [] },
      evidence: [], verification: [], attentionRequests: [], artifacts: [{ kind: "file", ref }] })
      .then(() => "accepted", (error: Error) => error.message);
  }

  it.each(["codex_app_server", "opencode_server", "pi_rpc", "acpx_runtime"])("gives the call for a workspace path to %s", async driverKind => {
    expect(await refusal(driverKind)).toContain('"filename":"march.csv","title":"march.csv","contentType":"text/csv","contentRef":"<path>"');
  });

  it.each([
    ["behind a question mark", "./out/march.csv?token=made-up-key", "march.csv"],
    ["behind a question mark, like a path", "./out/march.csv?next=/made-up-key.csv", "march.csv"],
    ["behind a hash", "file:///work/out/march.csv#access_token=made-up-key:12", "march.csv"],
    ["in a folder", "/work/made-up-key/march.csv:12", "march.csv"],
    ["in a name that is not a plain one", "./out/march.csv;token=made-up-key.csv", "<file name>"],
    ["in a name of no known type", "./out/made-up-key", "<file name>"],
    ["in the shape of a known key", `./out/ghp_${"madeupkey".repeat(4)}.csv`, "<file name>"],
  ])("does not repeat a made-up key %s", async (_where, ref, filename) => {
    const text = await refusal("codex_app_server", ref);
    expect(text).not.toMatch(/made-?up-?key/u);
    expect(text).toContain(`"filename":"${filename}"`);
  });

  it("stays whole for the longest plain name: the provider shows 1,024 characters", async () => {
    const name = `${"m".repeat(75)}.docx`;
    const text = await refusal("codex_app_server", `./out/${name}`);
    expect(text).toContain(`"filename":"${name}"`);
    expect(text.length).toBeLessThanOrEqual(1_024);
  });

  it.each(["cursor_cloud_api", "claude_managed_agents_api"])("gives the general advice to %s, whose files are elsewhere", async driverKind => {
    const text = await refusal(driverKind);
    expect(text).toContain("use register_deliverable for requested file outputs");
    expect(text).not.toContain("contentRef");
  });
});
