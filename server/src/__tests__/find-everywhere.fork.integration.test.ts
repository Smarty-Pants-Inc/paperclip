import { execFile } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readFile, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { is, sql } from "drizzle-orm";
import { getTableConfig, PgTable } from "drizzle-orm/pg-core";
import * as schema from "@paperclipai/db";
import {
  completionContracts, executionWorkspaceSnapshots, nativeRunResults, storedObjectDeletions, workAssessments, workspaceOperations,
  activityLog, agents, assets, companies, createDb, documents, documentRevisions, heartbeatRuns, heartbeatRunEvents,
  issueAttachments, issueComments, issueDocuments, issues, issueThreadInteractions, nativeHarnessBackups, nativeRunnerCheckpoints,
  providerTraceRecords, runnerApiResponseReservations, toolAccessAuditEvents, toolInvocations, type Db,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { buildNativeExecutionInput } from "../services/native-runtime/native-execution-input.js";
import { nativeRuntimeContextFixture } from "../services/native-runtime/runtime-context.test-fixture.js";
import { noWords, places, sealed } from "../../scripts/find-everywhere/places.js";
import type { Report } from "../../scripts/find-everywhere/report.js";

const server = fileURLToPath(new URL("../../", import.meta.url));
const hash = (s: string) => createHash("sha256").update(s).digest("hex");
const word = "not-for-the-manifest";
const companyId = randomUUID(), otherCompany = randomUUID(), agentId = randomUUID(), secondAgent = randomUUID();
const issueId = randomUUID(), otherIssue = randomUUID(), runId = randomUUID(), otherRun = randomUUID();
const next = randomUUID(), reader = randomUUID(), session = randomUUID(), recipient = randomUUID();
const comment = randomUUID(), attachment = randomUUID(), documentId = randomUUID(), answer = randomUUID(), asset = randomUUID();
const snapshot = `${companyId}/workspace-snapshots/${randomUUID()}/${randomUUID()}/${randomUUID()}.pcws`;
const scope = hash(randomUUID()), save = randomUUID(), loose = randomUUID(), log = `${companyId}/${agentId}/${runId}.ndjson`;
const trace = randomUUID() + ".ndjson";
const fileKey = `${companyId}/attachments/2026/01/01/${randomUUID()}-${word}.txt`;
const answerKey = `${companyId}/runner-api/${randomUUID()}-${word}.json`;
const backup = `${companyId}/native-harness-backups/${scope}`;
const copy = `${companyId}/workspace-recovery/conversations/${runId}`;
const started = new Date("2026-02-01T00:00:00Z");
let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db, home: string;
async function put(path: string) {
  await mkdir(dirname(path), { recursive: true });
  await writeFile(path, word);
}
async function command(kind: string, target: string, extra: Record<string, string> = {}, ok = true) {
  const out = join(home, randomUUID());
  const result = await promisify(execFile)(process.execPath, ["--import", "tsx", "scripts/find-everywhere.ts",
    "--company", companyId, "--" + kind, target, "--out", out], {
    cwd: server, timeout: 60_000, env: {
      PATH: process.env.PATH, HOME: home, PAPERCLIP_HOME: home, DATABASE_URL: database.connectionString,
      PAPERCLIP_STORAGE_PROVIDER: "local_disk", PAPERCLIP_STORAGE_LOCAL_DIR: join(home, "store"),
      RUN_LOG_BASE_PATH: join(home, "logs"), PROVIDER_TRACE_BASE_PATH: join(home, "traces"),
      PAPERCLIP_RUNNER_STATE_DIR: join(home, "sessions"), DO_NOT_TRACK: "1", E2E_TELEMETRY_DISABLED: "1", ...extra,
    },
  }).then(r => ({ ...r, code: 0 }), e => ({ code: e.code, stderr: e.stderr, stdout: e.stdout }));
  expect(result.code, result.stderr).toBe(ok ? 0 : 1);
  const bytes = await readFile(out, "utf8");
  for (const forbidden of [word, otherIssue, otherRun]) expect(bytes + result.stderr + result.stdout).not.toContain(forbidden);
  const { content, sha256 } = JSON.parse(bytes) as ReturnType<Report["finish"]>;
  expect(sha256).toBe(hash(JSON.stringify(content)));
  expect(content.version).toBe(1);
  expect(content.status).toBe(ok ? "OK" : "FAILED");
  return content;
}

async function sums() {
  const tables = await db.execute<{ name: string }>(sql`select tablename as name from pg_tables where schemaname = 'public' order by 1`);
  return db.execute(sql.join(tables.map(({ name }) => sql`
    select ${name}::text as name, count(*)::text, sum(hashtextextended(row_to_json(t)::text, 0)::numeric)::text
    from ${sql.identifier(name)} t`), sql` union all `));
}

describe("find-everywhere against migrated PostgreSQL and a disk store", () => {
  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "find-everywhere-"));
    database = await startEmbeddedPostgresTestDatabase("find-everywhere-db-");
    db = createDb(database.connectionString);
    await db.insert(companies).values([{ id: companyId, name: word, issuePrefix: "FND" }, { id: otherCompany, name: word, issuePrefix: "ELSE" }]);
    await db.insert(agents).values([agentId, secondAgent].map(id => ({ id, companyId, name: id })));
    await db.insert(issues).values([{ id: issueId, companyId, title: word }, { id: otherIssue, companyId, title: word },
      { id: otherCompany, companyId: otherCompany, title: word }]);
    const contractId = randomUUID(), resultId = randomUUID(), op = randomUUID();
    await db.insert(completionContracts).values({ companyId, issueId, id: contractId, revision: 1, schemaVersion: "v1",
      policyVersion: "v1", risk: "normal", completionAuthority: "agent", incompleteCriteriaPolicy: "hold", contractJson: { objective: word },
      canonicalSha256: hash(word), createdByActorType: "agent", createdByActorId: agentId });
    const base = { companyId, agentId, status: "succeeded", scopeKind: "issue", createdAt: started } as const;
    await db.insert(heartbeatRuns).values([
      { ...base, id: runId, nativeIssueId: issueId, completionContractId: contractId, contextSnapshot: { note: word }, nativeSessionId: session,
        stdoutExcerpt: word, stderrExcerpt: word, resultJson: { text: word }, runnerProfileJson: { text: word }, logRef: log, logStore: "local_file" },
      { ...base, contextSnapshot: { taskId: " " + issueId + " " }, id: next, startedAt: new Date(+started + 1), nativeSessionId: session },
      { ...base, issueId, id: reader, startedAt: new Date(+started + 2), agentId: secondAgent, nativeSessionId: recipient,
        contextSnapshot: { paperclipConversationSource: { [reader]: started.toISOString() } } },
      { ...base, issueId: otherIssue, id: otherRun },
    ]);
    await db.insert(nativeRunResults).values({ companyId, issueId, runId, id: resultId, completionContractId: contractId,
      serverFingerprint: hash(word), schemaStatus: "accepted", resultJson: { text: word }, canonicalSha256: hash(word) });
    await db.insert(workAssessments).values({ companyId, issueId, runId, contractId, resultId, triggerKind: "result",
      triggerActorCompanyId: companyId, priorIssueStatus: "in_progress", priorStatusVersion: 1, policyVersion: "v1",
      assessmentJson: { answer: word }, inputDigest: hash(word) });
    await db.insert(workspaceOperations).values({ id: op, companyId, heartbeatRunId: runId, phase: "save", stdoutExcerpt: word });
    await db.insert(executionWorkspaceSnapshots).values({ id: snapshot.split("/")[3], companyId, executionWorkspaceId: snapshot.split("/")[2]!,
      sourceOperationId: op, generation: 1, epoch: 1, objectKey: snapshot });
    await db.insert(storedObjectDeletions).values({ companyId, kind: "saved_response", objectKey: answerKey });
    await db.insert(heartbeatRunEvents).values(Array.from({ length: 69 }, (_, i) => ({
      companyId, runId, agentId, seq: i + 1, eventType: "turn.submitted", payload: { input: word },
    })));
    await db.insert(nativeRunnerCheckpoints).values({ companyId, runId, issueId, part: word, material: { value: word } });
    await db.insert(issueComments).values({ id: comment, issueId, companyId, body: word, createdByRunId: runId, authorAgentId: agentId });
    await db.insert(activityLog).values({ companyId, actorId: agentId, action: "issue.comment_added", entityType: "issue",
      entityId: issueId, details: { commentId: comment, bodySnippet: word } });
    await db.insert(issueThreadInteractions).values({ companyId, issueId, sourceCommentId: comment, kind: "ask_user_questions",
      title: word, payload: { version: 1, supersedeOnUserComment: false,
        questions: [{ id: "format", prompt: word, selectionMode: "single", required: true, options: [{ id: "text", label: word }] }] } });
    await db.insert(documents).values({ id: documentId, companyId, latestBody: word, title: word });
    await db.insert(documentRevisions).values({ documentId, companyId, revisionNumber: 1, body: word });
    await db.insert(issueDocuments).values({ documentId, companyId, issueId, key: word });
    await db.insert(assets).values([asset, answer].map(id => ({ id, companyId, objectKey: id === asset ? fileKey : answerKey,
      provider: "local_disk", originalFilename: word, byteSize: word.length, contentType: "text/plain", sha256: hash(word) })));
    await db.insert(issueAttachments).values({ id: attachment, issueId, companyId, assetId: asset, issueCommentId: comment });
    await db.insert(runnerApiResponseReservations).values({ companyId, runId, assetId: answer, reservedBytes: word.length });
    await db.insert(providerTraceRecords).values({ companyId, runId, provider: "test", traceRef: trace, requestedBy: agentId, expiresAt: new Date() });
    await db.insert(nativeHarnessBackups).values({ id: save, companyId, runId, issueId, scopeDigest: scope,
      manifestSha256: hash(word), status: "superseded", reference: { objectKey: backup + "/" + save + ".pchn" } });
    const invocation = randomUUID();
    await db.insert(toolInvocations).values({ id: invocation, companyId, runId, toolName: word });
    await db.insert(toolAccessAuditEvents).values({ companyId, action: "read", outcome: "success", details: { invocationId: invocation, note: word } });
    await put(join(home, "logs", log));
    await put(join(home, "traces", trace));
    await put(join(home, "sessions", scope, "runner", word));
    await put(join(home, "sessions", scope, "failover-backups/previous", word));
    for (const key of [answerKey, fileKey, snapshot, copy, backup + "/" + save + ".pchn", backup + "/" + loose + ".pchn",
      `${companyId}/run-event-copies/sealed/${runId}/${randomUUID()}.jsonl.gz.sealed`,
      `${companyId}/runner-checkpoints/${runId}/${randomUUID()}-1`,
      `${companyId}/workspace-recovery/conversations/${otherRun}`]) await put(join(home, "store", key));
  }, 180_000);
  afterAll(async () => {
    await database?.cleanup();
    if (home) await rm(home, { recursive: true, force: true });
  }, 30_000);

  it("classifies every migrated run/task table carrying text or JSON", async () => {
    const tables = await db.execute<{ name: string }>(sql`select table_name as name from information_schema.columns
      where table_schema = 'public' group by table_name
      having bool_or(column_name ~ '(^|_)(run|task|issue)_(id|ids|key)$')
      and bool_or(data_type in ('text', 'jsonb', 'json', 'character varying'))`);
    expect(tables.length).toBeGreaterThan(90);
    const names = new Set(tables.map(t => t.name));
    // Catch a schema addition before its migration has even been written.
    for (const table of Object.values(schema)) {
      if (!is(table, PgTable)) continue;
      const { name, columns } = getTableConfig(table);
      if (columns.some(c => /(^|_)(run|task|issue)_(id|ids|key)$/.test(c.name)) &&
          columns.some(c => /^(text|json|varchar)/.test(c.getSQLType()))) names.add(name);
    }
    expect([...names].filter(n => !(places[n] || sealed.includes(n) || n === "heartbeat_runs" || noWords[n]))).toEqual([]);
  });
  it("finds the whole task, including unreceipted saves; no row in any table changes", async () => {
    const before = await sums();
    const result = await command("issue", issueId);
    expect(await command("issue", issueId)).toEqual(result);
    expect(await sums()).toEqual(before);
    const own = result.groups["Its own"];
    expect(own.filter(f => f.source === "heartbeat_run_events")).toHaveLength(69);
    for (const source of ["issues", "issue_comments", "activity_log", "issue_thread_interactions", "documents", "document_revisions",
      "issue_attachments", "native_runner_checkpoints", "native_harness_backups", "runner_api_response_reservations",
      "provider_trace_records", "tool_access_audit_events", "work_assessments", "native_run_results", "stored_object_deletions",
      "workspace_operations", "execution_workspace_snapshots", "run logs", "provider traces", "runner journal", "failover-backups"]) {
      expect(own.some(f => f.source === source), source).toBe(true);
    }
    for (const key of [comment, attachment, documentId, asset, answer, runId, next, copy, snapshot, "sha256:" + hash(fileKey),
      "sha256:" + hash(answerKey), backup + "/" + loose + ".pchn", backup + "/" + save + ".pchn"]) {
      expect(own.some(f => f.id === key), key).toBe(true);
    }
    expect(own.filter(f => f.place === "store")).toHaveLength(8);
    expect(result.groups["Was given its words"].some(f => f.id === reader)).toBe(true);
    expect(result.outside).toEqual([
      ["history store and second copy", "history storage administrator"],
      ["hourly packs", "history storage administrator"],
      ["finished run archive", "archive administrator"],
      ["conversation search", "search and memory administrator"],
      ["Hindsight", "search and memory administrator"],
      ["agent computers and saved disks", "infrastructure administrator"],
      ["backups", "infrastructure administrator"],
    ].map(([place, owner]) => ({ place, owner, state: "NOT LOOKED AT" })));
  }, 90_000);
  it("separates later turns even for a shared session and another agent", async () => {
    const result = await command("run", runId);
    expect(result.groups["Its own"].some(f => f.id === backup + "/" + save + ".pchn")).toBe(true);
    expect(result.sessions).toContainEqual({ sessionId: session, runIds: [runId, next].sort() });
    expect(result.groups["Its own"].filter(f => f.source === "heartbeat_runs").map(f => f.id)).toEqual([runId]);
    expect(result.groups["Was given its words"].filter(f => f.source === "heartbeat_runs").map(f => f.id).sort()).toEqual([reader, next].sort());
  }, 60_000);
  it("does not widen a file or comment into its parent task", async () => {
    for (const [kind, key] of [["attachment", attachment], ["comment", comment], ["document", documentId]] as const) {
      const result = await command(kind, key);
      const ids = result.groups["Its own"].map(f => f.id);
      expect(ids, kind).toContain(key);
      expect(ids).not.toContain(issueId);
      expect(ids).not.toContain(kind === "document" ? attachment : documentId);
    }
  }, 150_000);
  it("derives an unreceipted scope from the native profile and lists every version, never fetching a body", async () => {
    const run = randomUUID(), task = randomUUID(), path = `${companyId}/workspace-recovery/conversations/${run}`;
    await db.insert(issues).values({ companyId, id: task, title: word });
    const execution = buildNativeExecutionInput({
      companyId, agentId, runId: run, normalizedSessionId: randomUUID(), taskPrompt: word,
      issue: { id: task, identifier: null, title: word, description: null, workMode: "standard" },
      workspace: { id: run, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
      completionContract: { id: randomUUID(), sha256: "sha256:" + hash(word), schemaVersion: "paperclip.run-result.v1",
        contract: { revision: "1", objective: word, criteria: [{ id: "one", requirement: word }] } },
      runtimeContext: nativeRuntimeContextFixture(),
    });
    await db.insert(heartbeatRuns).values({ companyId, agentId, id: run, issueId: task, scopeKind: "issue", nativeIssueId: task,
      nativeSessionId: execution.session.normalizedSessionId, runnerProfileJson: { nativeExecutionInput: execution } });
    const seen: string[] = [];
    const unexpected: string[] = [];
    let refuse = false;
    const store = createServer((req, res) => {
      const query = new URL(req.url!, "http://localhost").searchParams;
      const prefix = query.get("prefix")!;
      if (req.method !== "GET" || !query.has("versions") || !prefix) {
        unexpected.push(req.method!);
        res.writeHead(403).end();
        return;
      }
      if (refuse) { res.writeHead(403).end(); return; }
      seen.push(prefix);
      const common = "<LastModified>2026-01-01T00:00:00Z</LastModified>";
      let rows = "", nextPage = "";
      if (prefix === path) {
        if (!query.has("key-marker")) {
          rows = `<DeleteMarker><Key>${path}</Key><VersionId>v3</VersionId><IsLatest>true</IsLatest>${common}</DeleteMarker>`;
          nextPage = `<NextKeyMarker>${path}</NextKeyMarker><NextVersionIdMarker>v3</NextVersionIdMarker>`;
        } else if (query.get("key-marker") === path && query.get("version-id-marker") === "v3") {
          for (const [key, version] of [[path, "v2"], [path, "v1"], [path + "-neighbor", "wrong"]]) {
            rows += `<Version><Key>${key}</Key><VersionId>${version}</VersionId><IsLatest>false</IsLatest><Size>31</Size>${common}</Version>`;
          }
        }
      }
      res.setHeader("Content-Type", "application/xml");
      res.end(`<ListVersionsResult><IsTruncated>${!!nextPage}</IsTruncated>${nextPage}${rows}</ListVersionsResult>`);
    });
    await new Promise<void>(resolve => store.listen(0, "127.0.0.1", resolve));
    try {
      const config = {
        PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true",
        PAPERCLIP_STORAGE_S3_ENDPOINT: "http://127.0.0.1:" + (store.address() as AddressInfo).port,
        AWS_ACCESS_KEY_ID: randomUUID(), AWS_SECRET_ACCESS_KEY: randomUUID(),
      };
      const result = await command("run", run, config);
      expect(unexpected).toEqual([]);
      expect(seen.some(key => key.startsWith(companyId + "/native-harness-backups/"))).toBe(true);
      const objects = result.groups["Its own"].filter(f => f.place === "store");
      expect(objects.map(o => o.id)).toEqual([path, path, path]);
      expect(objects.map(o => o.state).sort()).toEqual(["current delete mark", "older", "older"]);
      expect(objects.map(o => o.bytes).sort()).toEqual([0, 31, 31]);
      refuse = true;
      expect((await command("run", run, config, false)).failed).toEqual(["object store"]);
    } finally { store.close(); }
  }, 90_000);
  it("refuses a foreign id and reports unreadable storage instead of an empty success", async () => {
    const denied = await command("issue", otherCompany, {}, false);
    expect(denied.failed).toEqual(["target"]);
    expect(denied.groups["Its own"]).toEqual([]);
    const bad = join(home, "link");
    await symlink(join(home, "store"), bad);
    const failed = await command("issue", issueId, { PAPERCLIP_STORAGE_LOCAL_DIR: bad }, false);
    expect(failed.failed).toEqual(["object store"]);
  }, 120_000);
});
