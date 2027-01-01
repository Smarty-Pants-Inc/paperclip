import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, renameSync, rmSync, writeFileSync } from "node:fs";
import { readFile, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, connectionGrants, heartbeatRuns, pluginManagedResources, plugins, projectWorkspaces, toolApplications, toolConnectionInstalls, toolConnections, toolPolicies } from "@paperclipai/db";
import { LOW_TRUST_PR_PROPOSE_TOOL_CLASS, LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { GIT_CREDENTIAL_TOKEN_ENV_KEY, createGitRemoteAuthProvider } from "../services/git-credentials.js";
import { resolveGitHubCompletionCredentials, resolveGitHubPullRequestProposalCredentials } from "../services/github-operation-credentials.js";
import { verifyNativePullRequestCompletion } from "../services/native-runtime/native-pull-request-completion.js";
import { company, processAgent, startServer, until, WITHOUT_PERIODIC_RECOVERY, type Json, type Server } from "./helpers/moved-task-server.js";

// Fork. A block policy stops a connection's tools. Marked with `shellGitHub: "refuse"`, it also keeps GitHub's keys away from
// the runs it fits. The real server runs real `process` agents. Each agent has a GitHub account of its own with a made-up
// key, and one live run whose shell answers when it is asked: which key do `git` and `gh` have now? `git` is the real one:
// `git credential fill` names the key that git would send to github.com. `gh` is a script that prints the key it was given.
// Nothing here talks to GitHub. For the work folders, the server's own `git` is a script in front of the real one. It plays a
// private GitHub, a folder of this test that refuses a command without a key, and writes down which key each fetch or clone had.

const REPOSITORY = "https://github.com/acme/private";
const REFUSED = "A block policy keeps GitHub credentials away from this run";

describe("a block policy that is marked to keep GitHub's keys out of the shell, on the real server (fork)", () => {
  let server: Server, c: Awaited<ReturnType<typeof company>>, bin: string;
  const post = (url: string, body: Json) => server.api<Json>(url, "POST", `/companies/${c.id}${url}`, body);
  const patchPolicy = (id: string, body: Json) => server.api<Json>("change policy", "PATCH", `/companies/${c.id}/tools/policies/${id}`, body);
  const block = (name: string, selectors: Json, config?: Json) =>
    post("/tools/policies", { name, policyType: "block", selectors, ...(config ? { config } : {}) });
  const mark = { shellGitHub: "refuse" };

  /** An agent's own GitHub account. No route saves a key that GitHub does not know, so the rows are written here. */
  async function account(agentId: string, key: string, kind: "oauth" | "pat") {
    const secret = await post("/secrets", { name: key, value: key });
    const [app] = await server.db.insert(toolApplications).values({ companyId: c.id, name: key, type: "mcp_http" }).returning();
    const [connection] = await server.db.insert(toolConnections).values({ companyId: c.id, applicationId: app!.id, name: key, uid: key,
      transport: "mcp_remote", authKind: kind === "pat" ? "api_key" : "oauth", status: "active", enabled: true, credentialPolicy: "per_agent",
      config: { sourceTemplateKey: "github" }, credentialRefs: kind === "pat"
        ? [{ name: "authorization", placement: "header", key: "Authorization", secretId: secret.id, version: "latest" }] : [] }).returning();
    await server.db.insert(toolConnectionInstalls).values({ companyId: c.id, connectionId: connection!.id, targetType: "agent", targetId: agentId });
    await server.db.insert(connectionGrants).values({ companyId: c.id, connectionId: connection!.id, kind: "agent", subjectAgentId: agentId, status: "active",
      credentialSecretRefs: [{ secretId: secret.id, configPath: kind === "pat" ? "credentials.authorization" : "oauth.access_token", versionSelector: "latest" }],
      providerTenant: kind === "pat" ? {} : { github: { userId: key, login: key, installationCount: 1, repositoryCount: 1,
        repositorySelection: "selected", installationIds: ["1"], installationOwnerLogins: ["acme"] } } });
  }

  /** An agent with its account. Its shell waits on a named pipe, so each question is answered by the same live run. */
  async function shellAgent(name: string, kind: "oauth" | "pat" = "oauth") {
    const dir = path.join(server.agentDir, name);
    mkdirSync(dir);
    execFileSync("mkfifo", [path.join(dir, "ask"), path.join(dir, "answer")]);
    const id = await processAgent(server, c.id, name, `while read -r line < '${dir}/ask'; do
        if [ "$line" != now ]; then eval "$line" > '${dir}/answer' 2>&1; continue; fi
        { printf 'protocol=https\\nhost=github.com\\npath=acme/private\\n\\n' | git credential fill 2>&1; gh api repos/acme/private 2>&1; } > '${dir}/answer'
      done`);
    await server.api("set the agent's PATH", "PATCH", `/agents/${id}`, { adapterConfig: { env: { PATH: `${bin}:${process.env.PATH}`, GIT_TERMINAL_PROMPT: "0" } } });
    await account(id, `key-of-${name}`, kind);
    const shell = async () => {
      await writeFile(path.join(dir, "ask"), "now\n");
      const said = await readFile(path.join(dir, "answer"), "utf8");
      return { git: /^password=(.*)$/m.exec(said)?.[1] ?? null, gh: /^gh has (.+)$/m.exec(said)?.[1] ?? null, refused: said.includes(REFUSED) };
    };
    /** The agent itself calls the server, from inside its run and with that run's own key. Gives back the HTTP status. */
    const calls = async (method: string, url: string, body: Json) => {
      const file = path.join(dir, "body.json");
      await writeFile(file, JSON.stringify(body));
      await writeFile(path.join(dir, "ask"), `curl -s -o /dev/null -w '%{http_code}' -X ${method} "${server.base}/api${url}" -H "Authorization: Bearer $PAPERCLIP_API_KEY" -H "x-paperclip-run-id: $PAPERCLIP_RUN_ID" -H 'content-type: application/json' -d @'${file}'\n`);
      return Number(await readFile(path.join(dir, "answer"), "utf8"));
    };
    /** Any other command in its shell. */
    const does = async (command: string) => {
      await writeFile(path.join(dir, "ask"), `${command}\n`);
      return (await readFile(path.join(dir, "answer"), "utf8")).trim();
    };
    return { id, key: `key-of-${name}`, shell, calls, does };
  }
  type ShellAgent = Awaited<ReturnType<typeof shellAgent>>;
  const has = (agent: ShellAgent) => ({ git: agent.key, gh: agent.key, refused: false });
  const none = { git: null, gh: null, refused: true };

  const liveRun = (issueId: string) => until("the task's run", async () =>
    (await server.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, c.id), eq(heartbeatRuns.status, "running"))))
      .find(run => run.contextSnapshot?.issueId === issueId && run.activeIdentityContextId));
  async function start(agent: ShellAgent, projectId?: string) {
    const issue = await post("/issues", { title: `Work of ${agent.key}`, status: "todo", assigneeAgentId: agent.id, ...(projectId ? { projectId } : {}) });
    return { issueId: issue.id as string, runId: (await liveRun(issue.id)).id };
  }
  async function startRoutine(id: string) {
    const { linkedIssueId } = await server.api<Json>("run routine", "POST", `/routines/${id}/run`, { source: "manual" });
    return { issueId: linkedIssueId as string, runId: (await liveRun(linkedIssueId)).id };
  }
  /** The agent wakes itself for a task, and the wake joins its running run: that writes the task, and the project it is in now, into the run's context. */
  async function wakesItself(agent: ShellAgent, runId: string, issueId: string, projectId: string) {
    expect(await agent.calls("POST", `/agents/${agent.id}/wakeup`, { source: "on_demand", payload: { issueId } }), "it wakes itself").toBe(202);
    await until("the wake to join the running run", async () => {
      const [run] = await server.db.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, c.id), eq(heartbeatRuns.id, runId), eq(heartbeatRuns.status, "running")));
      return run?.context?.issueId === issueId && run.context.projectId === projectId;
    });
  }

  async function open(env: Record<string, string>, projects: string[]) {
    // No agent here uses a provider, so its loader stays out of the environment that the server hands to a shell.
    server = await startServer({ NODE_OPTIONS: "", ...env });
    c = await company(server, "shell", projects);
    bin = path.join(server.work, "bin");
    mkdirSync(bin);
    writeFileSync(path.join(bin, "gh"), `#!/bin/sh\necho "gh has $GH_TOKEN"\n`, { mode: 0o755 });
  }
  beforeAll(() => open(WITHOUT_PERIODIC_RECOVERY, ["here", "there", "private"]), 600_000);
  afterAll(async () => {
    vi.unstubAllEnvs();
    await server?.stop();
  }, 120_000);

  it("refuses the key to the marked agent alone, from the next request on, until the mark is taken off", async () => {
    const closed = await shellAgent("closed"), worker = await shellAgent("worker"), other = await shellAgent("other");
    const { issueId } = await start(closed);
    for (const agent of [worker, other]) await start(agent);
    const all = async () => ({ closed: await closed.shell(), worker: await worker.shell(), other: await other.shell() });
    expect(await all()).toEqual({ closed: has(closed), worker: has(worker), other: has(other) });

    await block("Worker without GitHub tools", { agentIds: [worker.id] });
    await post("/tools/policies", { name: "Allowed first", policyType: "allow", priority: 0, selectors: { agentId: closed.id } });
    const policy = await block("Closed", { agentId: closed.id });
    expect(await all(), "a block without the mark changes nothing").toEqual({ closed: has(closed), worker: has(worker), other: has(other) });

    expect(await patchPolicy(policy.id, { config: mark })).toMatchObject({ policyType: "block", config: mark });
    expect(await all()).toEqual({ closed: none, worker: has(worker), other: has(other) });
    await patchPolicy(policy.id, { enabled: false });
    expect(await closed.shell(), "a policy that is switched off").toEqual(has(closed));
    await patchPolicy(policy.id, { enabled: true });
    expect(await closed.shell()).toEqual(none);
    await patchPolicy(policy.id, { config: null });
    const elsewhere = await company(server, "elsewhere", []);
    await server.api("block in another company", "POST", `/companies/${elsewhere.id}/tools/policies`, { name: "Closed", policyType: "block", selectors: { issueId }, config: mark });
    expect(await all(), "the mark is taken off, and another company has one").toEqual({ closed: has(closed), worker: has(worker), other: has(other) });
    await patchPolicy(policy.id, { config: mark });
    expect(await closed.shell()).toEqual(none);
    const copy = await server.api<Json>("copy the policy", "POST", `/companies/${c.id}/tools/policies/${policy.id}/duplicate`, {});
    expect(copy, "a copy has the mark, and starts switched off").toMatchObject({ config: mark, enabled: false });
    await server.api("delete the policy", "DELETE", `/companies/${c.id}/tools/policies/${policy.id}`);
    expect(await closed.shell(), "the policy is deleted").toEqual(has(closed));
    // No request saves this.
    await server.db.update(toolPolicies).set({ selectors: {}, config: mark }).where(and(eq(toolPolicies.companyId, c.id), eq(toolPolicies.id, copy.id)));
    await server.db.update(toolPolicies).set({ enabled: true }).where(and(eq(toolPolicies.companyId, c.id), eq(toolPolicies.id, copy.id)));
    expect.soft(await all(), "a marked policy that names nobody").toEqual({ closed: has(closed), worker: has(worker), other: has(other) });
    await patchPolicy(copy.id, { config: null, enabled: false });
  }, 300_000);

  it("keeps the task and the routine that a run started with, when a person deletes the task and the agent takes up another one", async () => {
    const byTask = await shellAgent("by-task"), byRoutine = await shellAgent("by-routine");
    const routine = await post("/routines", { title: "Look every week", assigneeAgentId: byRoutine.id, projectId: c.projects.here });
    const cases = [[byTask, await start(byTask, c.projects.here), "issueId"], [byRoutine, await startRoutine(routine.id), "routineId"]] as const;
    for (const [agent, run, names] of cases) {
      expect(await agent.shell()).toEqual(has(agent));
      const policy = await block(`Closed by ${names}`, { [names]: names === "issueId" ? run.issueId : routine.id }, mark);
      expect(await agent.shell(), names).toEqual(none);
      await server.api("delete the task", "DELETE", `/issues/${run.issueId}`);
      const next = (await post("/issues", { title: `Next of ${agent.key}`, status: "backlog", projectId: c.projects.there })).id as string;
      expect(await agent.calls("PATCH", `/issues/${next}`, { assigneeAgentId: agent.id, status: "todo" })).toBe(200);
      expect(await agent.calls("POST", `/issues/${next}/checkout`, { agentId: agent.id, expectedStatuses: ["todo"] })).toBe(200);
      await wakesItself(agent, run.runId, next, c.projects.there!);
      expect.soft(await agent.shell(), `${names}, it works on another task`).toEqual(none);
      await patchPolicy(policy.id, { enabled: false });
      expect(await agent.shell(), `${names}, switched off`).toEqual(has(agent));
    }
  }, 300_000);

  it("fits a run by its project, its routine or its task, whatever tools the policy names", async () => {
    const roaming = await shellAgent("roaming"), routineAgent = await shellAgent("routine"), task = await shellAgent("task");
    const moved = await start(roaming, c.projects.here);
    const { issueId } = await start(task);
    const routine = await post("/routines", { title: "Look every day", assigneeAgentId: routineAgent.id, projectId: c.projects.there });
    // A plugin manages this one, so its task doesn't name the routine. Only an installed plugin makes these rows.
    const managedAgent = await shellAgent("managed");
    const managed = await post("/routines", { title: "Look every night", assigneeAgentId: managedAgent.id, projectId: c.projects.there });
    const pluginKey = "made-up.nightly";
    const [plugin] = await server.db.insert(plugins).values({ pluginKey, packageName: pluginKey, version: "1.0.0", status: "disabled",
      manifestJson: { id: pluginKey, displayName: "Nightly" } as never }).returning();
    await server.db.insert(pluginManagedResources).values({ companyId: c.id, pluginId: plugin!.id, pluginKey, resourceKind: "routine", resourceKey: "nightly",
      resourceId: managed.id, defaultsJson: { issueTemplate: { surfaceVisibility: "plugin_operation", originId: "nightly" } } });
    for (const { id } of [routine, managed]) {
      const run = await startRoutine(id);
      expect((await server.api<Json>("read the routine's task", "GET", `/issues/${run.issueId}`)).originId).toBe(id === managed.id ? "nightly" : id);
    }
    const all = async () => ({ roaming: await roaming.shell(), routine: await routineAgent.shell(), managed: await managedAgent.shell(), task: await task.shell() });
    expect(await all()).toEqual({ roaming: has(roaming), routine: has(routineAgent), managed: has(managedAgent), task: has(task) });

    const pair = await block("One agent in one project", { agentId: roaming.id, projectId: c.projects.there }, mark);
    await block("Another agent in that project", { agentId: task.id, projectId: c.projects.here }, mark);
    expect(await all(), "the agent and the project have to fit together").toEqual({ roaming: has(roaming), routine: has(routineAgent), managed: has(managedAgent), task: has(task) });
    await patchPolicy(pair.id, { selectors: { agentId: roaming.id, projectId: c.projects.here } });
    expect(await all()).toEqual({ roaming: none, routine: has(routineAgent), managed: has(managedAgent), task: has(task) });
    await patchPolicy(pair.id, { enabled: false });
    expect(await roaming.shell()).toEqual(has(roaming));

    await block("One project", { projectId: c.projects.here, toolName: "create_pull_request" }, mark);
    expect(await all()).toEqual({ roaming: none, routine: has(routineAgent), managed: has(managedAgent), task: has(task) });
    expect(await roaming.calls("PATCH", `/issues/${moved.issueId}`, { projectId: c.projects.there }), "the agent moves its own task").toBe(200);
    expect(await roaming.shell(), "its task moved while it runs").toEqual(none);
    await wakesItself(roaming, moved.runId, moved.issueId, c.projects.there!);
    expect(await roaming.shell(), "a wake has joined the run after its task moved").toEqual(none);

    const visitor = await shellAgent("visitor"), visit = await start(visitor, c.projects.there);
    const goes = async (project: string) => expect(await visitor.calls("PATCH", `/issues/${visit.issueId}`, { projectId: c.projects[project] })).toBe(200);
    expect(await visitor.shell()).toEqual(has(visitor));
    await goes("here");
    expect(await visitor.shell(), "its task is in the marked project now").toEqual(none);
    await goes("there");
    expect(await visitor.shell(), "its task has left the marked project").toEqual(has(visitor));
    await goes("here");
    await wakesItself(visitor, visit.runId, visit.issueId, c.projects.here!);
    await goes("there");
    expect(await visitor.shell(), "its task has left, but a wake joined the run while it was there").toEqual(none);

    await block("One routine", { routineIds: [routine.id] }, mark);
    expect(await all()).toEqual({ roaming: none, routine: none, managed: has(managedAgent), task: has(task) });
    await block("The managed routine", { routineId: managed.id }, mark);
    expect(await all()).toEqual({ roaming: none, routine: none, managed: none, task: has(task) });
    await block("One task", { issueId }, mark);
    expect(await all()).toEqual({ roaming: none, routine: none, managed: none, task: none });
  }, 300_000);

  it("refuses the key for a work folder, a proposed pull request and the merge check, also from a personal access token", async () => {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", masterKeyFile(server));
    const projectId = c.projects.private!;
    const cases = [];
    for (const [name, kind, lowTrust] of [["oauth", "oauth", false], ["pat", "pat", false], ["low-oauth", "oauth", true], ["low-pat", "pat", true]] as const) {
      const agent = await shellAgent(name, kind);
      const run = await start(agent, projectId);
      await agent.shell(); // Its shell answers, so its work folder is prepared.
      cases.push({ name, kind, lowTrust, agent, run });
    }
    // Only now, so that no start clones it from GitHub.
    await server.db.insert(projectWorkspaces).values({ companyId: c.id, projectId, name: "private", sourceType: "git_repo", repoUrl: REPOSITORY, isPrimary: true });
    for (const { name, kind, lowTrust, agent, run } of cases) {
      if (lowTrust) {
        const authorizationPolicy = { trustPreset: LOW_TRUST_REVIEW_PRESET, trustBoundary: { mode: LOW_TRUST_REVIEW_PRESET, companyId: c.id,
          projectIds: [projectId], allowedToolClasses: ["git.read", LOW_TRUST_PR_PROPOSE_TOOL_CLASS] } };
        await server.db.update(agents).set({ permissions: { trustPreset: LOW_TRUST_REVIEW_PRESET, authorizationPolicy } }).where(and(eq(agents.companyId, c.id), eq(agents.id, agent.id)));
      }
      const scope = { companyId: c.id, agentId: agent.id, runId: run.runId };
      // Only a run with this binding has its pull request checked at completion. Every run here is one of a `process` agent.
      await server.db.update(heartbeatRuns).set({ nativeIssueId: run.issueId }).where(and(eq(heartbeatRuns.companyId, c.id), eq(heartbeatRuns.id, run.runId)));
      const keys = async () => ({
        folder: (await createGitRemoteAuthProvider(server.db, c.id, { agentId: agent.id, heartbeatRunId: run.runId, issueId: run.issueId,
          purpose: "workspace_prepare" })(REPOSITORY))?.env[GIT_CREDENTIAL_TOKEN_ENV_KEY],
        proposal: await resolveGitHubPullRequestProposalCredentials(server.db, { ...scope, projectId, remoteUrl: REPOSITORY })
          .then(result => result.status === "available" ? result.token : result.reason),
        mergeCheck: await resolveGitHubCompletionCredentials(server.db, { companyId: c.id, issueId: run.issueId, runId: run.runId })
          .then(result => result.env[GIT_CREDENTIAL_TOKEN_ENV_KEY] ?? ("reason" in result && result.reason === REFUSED ? REFUSED : "")),
      });
      // A standard run's work folder and every merge check take no personal access token, and low trust gets no merge check, today as before.
      const open = { folder: kind === "pat" && !lowTrust ? "" : agent.key, proposal: agent.key, mergeCheck: kind === "pat" || lowTrust ? "" : agent.key };
      expect(await keys(), name).toEqual(open);
      const policy = await block(`Closed ${name}`, { agentId: agent.id });
      expect(await keys(), `${name}, a block without the mark`).toEqual(open);
      await patchPolicy(policy.id, { config: mark });
      expect(await keys(), `${name}, marked`).toEqual({ folder: "", proposal: REFUSED, mergeCheck: REFUSED });
      // The one who finishes the task has to hear that waiting for the merge does not help.
      const report = { artifacts: [{ kind: "pull_request", ref: `${REPOSITORY}/pull/42` }] };
      await expect.soft(verifyNativePullRequestCompletion(server.db, { companyId: c.id, issueId: run.issueId, runId: run.runId }, report), name)
        .rejects.toThrow(/A block policy keeps GitHub credentials away from this run.*acme\/private#42.*Waiting does not change that/);
      await patchPolicy(policy.id, { config: {} });
      expect(await keys(), `${name}, the mark taken off`).toEqual(open);

      if (name !== "oauth") continue;
      // A run from before the identity records. The server then falls back to other keys: the agent's own, or the company's for the merge check.
      await server.db.update(heartbeatRuns).set({ activeIdentityContextId: null }).where(and(eq(heartbeatRuns.companyId, c.id), eq(heartbeatRuns.id, run.runId)));
      const mergeCheck = () => resolveGitHubCompletionCredentials(server.db, { companyId: c.id, issueId: run.issueId, runId: run.runId });
      const folder = async () => (await createGitRemoteAuthProvider(server.db, c.id, { agentId: agent.id, heartbeatRunId: run.runId, issueId: run.issueId,
        purpose: "workspace_prepare" })(REPOSITORY))?.env[GIT_CREDENTIAL_TOKEN_ENV_KEY];
      expect([(await mergeCheck()).status, await folder()], "without an identity record").toEqual(["absent", agent.key]);
      await patchPolicy(policy.id, { config: mark });
      expect.soft(await mergeCheck(), "without an identity record, marked").toMatchObject({ status: "unavailable", reason: REFUSED });
      expect.soft(await folder(), "without an identity record, marked").toBe("");
      await patchPolicy(policy.id, { enabled: false });
    }
  }, 300_000);

  it("saves the mark only where it takes effect", async () => {
    const save = (body: Json) => post("/tools/policies", { name: "Refused", selectors: { projectId: c.projects.here }, ...body });
    await expect(save({ policyType: "block", config: { shellGitHub: "allow" } })).rejects.toThrow("422");
    await expect(save({ policyType: "block", config: { ...mark, limit: 1 } })).rejects.toThrow("422");
    await expect(save({ policyType: "block", config: mark, conditions: { context: { requireIssue: true } } })).rejects.toThrow("422");
    await expect(save({ policyType: "require_approval", config: mark })).rejects.toThrow("422");
    await expect(save({ policyType: "allow", config: mark })).rejects.toThrow("422");
    await expect(save({ policyType: "rate_limit", config: { ...mark, limit: 5, windowSeconds: 60 } })).rejects.toThrow("422");
    const marked = await block("Marked", { projectId: c.projects.here }, mark);
    await expect(patchPolicy(marked.id, { policyType: "rate_limit", config: { ...mark, limit: 5, windowSeconds: 60 } })).rejects.toThrow("422");
    await expect(patchPolicy(marked.id, { policyType: "allow" })).rejects.toThrow("422");
  });

  it("saves the mark only if the policy names an agent, a project, a routine or a task, without a slip", async () => {
    const id = await processAgent(server, c.id, "slips", "true");
    const slips = [{}, { actorType: "agent" }, { toolName: "create_pull_request" }, { agentID: id }, { agent: id }, { agentId: [id] }, { agentIds: [] },
      { agentId: "" }, { agentId: "Closed" }, { agentId: id.toUpperCase() }, { agentId: id, projectID: id }, { agentIds: [id, ""] },
      { agentId: null }, { projectId: "Here" }, { agentId: id, agentIds: [id] }, { agentId: id, actorType: "user" }, { agentId: id, riskLevel: "hgih" },
      { agentId: id, toolName: " " }];
    const saved: string[] = [];
    /** The policy, or null if the server refuses it as wrong. */
    const tried = (save: Promise<Json>) => save.catch((error: unknown) => { if (/ -> 4\d\d /.test(String(error))) return null; throw error; });
    for (const [index, selectors] of slips.entries()) {
      const policy = await tried(block(`Slip ${index}`, selectors, mark));
      if (!policy) continue;
      saved.push(JSON.stringify(selectors));
      await patchPolicy(policy.id, { enabled: false });
    }
    expect(saved, "these close the shell for others, or for nobody").toEqual([]);

    const plain = await block("A slip without the mark is saved as before", { agentID: id });
    await patchPolicy(plain.id, { enabled: false, selectors: { agentId: id.toUpperCase(), agent: id } });
    await expect(patchPolicy(plain.id, { config: mark }), "the mark on a policy that has a slip").rejects.toThrow("422");
    const [connection] = await server.db.select({ id: toolConnections.id }).from(toolConnections).where(eq(toolConnections.companyId, c.id)).limit(1);
    const named = await block("Named", { agentIds: [id], actorType: "agent", connectionId: connection!.id, riskLevels: ["write"] }, mark);
    await expect(patchPolicy(named.id, { selectors: {} })).rejects.toThrow("422");
    await expect(patchPolicy(named.id, { selectors: { agentID: id } })).rejects.toThrow("422");
    expect(await patchPolicy(named.id, { selectors: {}, config: null, enabled: false }), "without the mark").toMatchObject({ selectors: {}, config: null });

    const nobody = "00000000-0000-4000-8000-000000000000";
    for (const selectors of [{ agentId: id, toolName: " padded " }, { agentId: id, toolNames: ["*", " padded "] }, { agentIds: [id, id] }, { projectId: nobody }, { issueIds: [nobody] }]) {
      const right = await block(`No slip: ${JSON.stringify(selectors)}`, selectors, mark);
      expect(right).toMatchObject({ selectors, config: mark });
      expect(await patchPolicy(right.id, { conditions: null, enabled: false })).toMatchObject({ selectors, config: mark, enabled: false });
    }
  });

  it("saves no slip when one person sets the mark while another one changes the selectors", async () => {
    const id = await processAgent(server, c.id, "twice", "true");
    const outcomes = new Set<string>();
    for (let round = 0; round < 40; round += 1) {
      const policy = await block(`Two at once ${round}`, { agentId: id });
      const both = await Promise.allSettled([patchPolicy(policy.id, { config: mark }), patchPolicy(policy.id, { selectors: { agentID: id } })]);
      const [row] = await server.db.select().from(toolPolicies).where(and(eq(toolPolicies.companyId, c.id), eq(toolPolicies.id, policy.id)));
      outcomes.add(JSON.stringify({ refused: both.filter(one => one.status === "rejected" && String(one.reason).includes(" -> 422 ")).length, config: row!.config, selectors: Object.keys(row!.selectors) }));
      await server.api("delete the policy", "DELETE", `/companies/${c.id}/tools/policies/${policy.id}`);
    }
    // Whoever comes second is refused.
    for (const outcome of outcomes) expect([
      JSON.stringify({ refused: 1, config: mark, selectors: ["agentId"] }), JSON.stringify({ refused: 1, config: null, selectors: ["agentID"] })]).toContain(outcome);
  });

  describe("and a work folder that the server has closed", () => {
    const github = mkdtempSync(path.join(os.tmpdir(), "paperclip-private-github-"));
    beforeAll(async () => {
      await server.stop();
      // The server closes the folder of a finished task at once, and only with its periodic work.
      await open({ PAPERCLIP_WORKSPACE_REAPER_COOLDOWN_DAYS: "0", GITHUB_TOKEN: "key-of-server", PATH: `${playPrivateGitHub(github)}:${process.env.PATH}` }, []);
      await server.api("isolated work folders", "PATCH", "/instance/settings/experimental", { enableIsolatedWorkspaces: true });
    }, 600_000);
    afterAll(() => {
      if (process.env.MOVED_TASK_KEEP_WORK !== "1") rmSync(github, { recursive: true, force: true });
    });

    it("prepares a closed work folder without a key, whoever opens its task again", async () => {
      const closed = await shellAgent("reopened"), other = await shellAgent("neighbour"), third = await shellAgent("third");
      const { id: projectId } = await post("/projects", { name: "Private repository", workspace: { name: "private", repoUrl: REPOSITORY, sourceType: "git_repo", isPrimary: true },
        executionWorkspacePolicy: { enabled: true, defaultMode: "isolated_workspace", workspaceStrategy: { type: "git_worktree", baseRef: "origin/main" } } });
      const folderOf = async (issueId: string) => {
        const { executionWorkspaceId } = await server.api<Json>("read the task", "GET", `/issues/${issueId}`);
        return server.api<Json>("read the folder", "GET", `/execution-workspaces/${executionWorkspaceId}`);
      };
      /** The task's run: what its folder holds. Then the agent sets the task to done, and the server closes the folder. */
      const works = async (agent: ShellAgent, issueId: string) => {
        const run = await liveRun(issueId);
        await agent.does("true"); // Its shell answers, so its work folder is prepared.
        const text = await agent.does(`cat '${(await folderOf(issueId)).cwd}/notes.txt'`);
        expect(await agent.calls("PATCH", `/issues/${issueId}`, { status: "done" })).toBe(200);
        await agent.does("exit");
        await until("the end of the run", async () => (await server.db.select({ status: heartbeatRuns.status }).from(heartbeatRuns)
          .where(and(eq(heartbeatRuns.companyId, c.id), eq(heartbeatRuns.id, run.id))))[0]?.status === "succeeded");
        await until("the closed folder", async () => { const { status, cwd } = await folderOf(issueId); return status === "archived" && !existsSync(cwd); });
        return text;
      };
      const task = async (agent: ShellAgent, title: string) => (await post("/issues", { title, status: "todo", assigneeAgentId: agent.id, projectId })).id as string;
      const opens = (issueId: string, body: Json = {}) => server.api<Json>("a person opens the task again", "PATCH", `/issues/${issueId}`, { status: "todo", ...body });
      /** The keys that the server has fetched with since the last question. */
      const keys = () => [...new Set(serverFetches(github))];

      await post("/secrets", { name: "GITHUB_TOKEN", value: "key-of-company" });
      push(github, "one");
      const own = await task(closed, "Its own");
      expect(await works(closed, own)).toBe("one");
      const given = await task(other, "Given away"), checkedOut = await task(other, "Checked out"), moved = await task(other, "Moved"), kept = await task(other, "Kept");
      const handedOver = await task(other, "Handed over"), handedToMarked = await task(other, "Handed over to the marked one");
      for (const issueId of [given, checkedOut, moved, kept, handedOver, handedToMarked]) expect(await works(other, issueId)).toBe("one");
      expect(keys().sort()).toEqual([other.key, closed.key].sort());

      push(github, "two");
      const policy = await block("Closed", { agentId: closed.id }, mark);
      const errand = await start(closed);
      expect(await closed.calls("PATCH", `/issues/${own}`, { status: "todo" }), "the agent opens its own task again").toBe(200);
      expect(await closed.calls("PATCH", `/issues/${errand.issueId}`, { status: "done" })).toBe(200);
      await closed.does("exit");
      expect.soft(await works(closed, own), "its own task, opened by itself").toBe("one");
      expect.soft(keys(), "it opened its own task").toEqual(["none"]);
      await opens(own);
      expect.soft(await works(closed, own), "its own task, opened by a person").toBe("one");
      await opens(own, { comment: "Once more, please." });
      expect.soft(await works(closed, own), "its own task, opened by a person's comment").toBe("one");
      await opens(given, { comment: "Please take this over.", assigneeAgentId: closed.id });
      expect.soft(await works(closed, given), "a closed task that a person gives it").toBe("one");
      await server.api("a person takes the closed task from its agent", "PATCH", `/issues/${checkedOut}`, { assigneeAgentId: null });
      await server.api("a person checks the task out for the agent", "POST", `/issues/${checkedOut}/checkout`, { agentId: closed.id, expectedStatuses: ["done"] });
      expect.soft(await works(closed, checkedOut), "a closed task that a person checks out for it").toBe("one");
      expect.soft(keys(), "a person opened the tasks").toEqual(["none"]);

      const quiet = await post("/projects", { name: "Marked project" });
      await block("Closed project", { projectId: quiet.id }, mark);
      await opens(moved, { comment: "This belongs here.", projectId: quiet.id });
      expect.soft(await works(other, moved), "a closed task that a person moves to a marked project").toBe("one");
      expect.soft(keys(), "a person moved the task").toEqual(["none"]);

      // One request gives a task from one agent to another and moves it. The old agent never works in the new project.
      const annex = await post("/projects", { name: "Annex" });
      await block("The old agent in the new project", { agentId: other.id, projectId: annex.id }, mark);
      await opens(handedOver, { comment: "For you, and over there.", assigneeAgentId: third.id, projectId: annex.id });
      expect.soft(await works(third, handedOver), "a mark that fits neither the task as it was nor as it is now").toBe("two");
      expect.soft(keys(), "a mark that fits neither").not.toContain("none");
      await block("The new agent in the new project", { agentId: third.id, projectId: annex.id }, mark);
      push(github, "two and a half");
      await opens(handedToMarked, { comment: "For you, and over there.", assigneeAgentId: third.id, projectId: annex.id });
      expect.soft(await works(third, handedToMarked), "a mark that fits the task as it is now").toBe("two");
      expect.soft(keys(), "a mark that fits the task as it is now").toEqual(["none"]);

      await opens(kept);
      expect(await works(other, kept), "an agent without a mark there").toBe("two and a half");
      expect(keys()).toContain(other.key);

      // Without the server's own clone there is nothing to go on with.
      const clone = path.join(server.work, "home/instances/moved-task/projects", c.id, projectId, "private");
      renameSync(clone, `${clone}-away`);
      const reason = "A block policy keeps GitHub credentials away from this task";
      await expect(opens(own, { comment: "Once more, please." })).rejects.toThrow(reason);
      await opens(own);
      const failed = await until("the run that cannot start", async () => (await server.db.select().from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, c.id), eq(heartbeatRuns.issueId, own), eq(heartbeatRuns.status, "failed"))))[0]);
      expect(failed).toMatchObject({ errorCode: "setup_failed", error: expect.stringContaining(reason) });
      expect(keys()).toEqual(["none"]);
      renameSync(`${clone}-away`, clone);

      push(github, "three");
      await patchPolicy(policy.id, { config: null });
      await opens(own);
      expect(await works(closed, own), "the mark is taken off").toBe("three");
      expect(keys()).toEqual([closed.key]);
    }, 600_000);
  });
});

/** The key the server encrypts its secrets with: this process reads the same rows. */
function masterKeyFile(server: Server): string {
  const config = JSON.parse(readFileSync(path.join(server.work, "home/instances/moved-task/config.json"), "utf8")) as { secrets?: { localEncrypted?: { keyFilePath?: string } } };
  return config.secrets?.localEncrypted?.keyFilePath ?? path.join(server.work, "home/instances/moved-task/secrets/master.key");
}

/** The server's `git`, as the note at the top says, in a folder for its PATH. */
function playPrivateGitHub(github: string): string {
  const bin = path.join(github, "bin"), git = execFileSync("sh", ["-c", "command -v git"], { encoding: "utf8" }).trim();
  mkdirSync(bin);
  execFileSync(git, ["init", "-q", "--bare", "-b", "main", path.join(github, "acme/private.git")]);
  execFileSync(git, ["init", "-q", "-b", "main", path.join(github, "source")]);
  writeFileSync(path.join(bin, "git"), `#!/bin/sh
for word in "$@"; do case "$word" in fetch|clone|ls-remote)
  echo "\${PAPERCLIP_GIT_TOKEN:-none}" >> '${github}/fetches'
  [ -n "$PAPERCLIP_GIT_TOKEN" ] || { echo "fatal: could not read Username for 'https://github.com': terminal prompts disabled" >&2; exit 128; }
  exec '${git}' -c "url.file://${github}/.insteadOf=https://github.com/" "$@" ;;
esac; done
exec '${git}' "$@"
`, { mode: 0o755 });
  return bin;
}

/** Somebody pushes a new version to the private repository. */
function push(github: string, text: string) {
  const git = (...args: string[]) => execFileSync("git", ["-C", path.join(github, "source"), "-c", "user.name=T", "-c", "user.email=t@example.test", ...args]);
  writeFileSync(path.join(github, "source/notes.txt"), text);
  git("add", ".");
  git("commit", "-qm", text);
  git("push", "-q", path.join(github, "acme/private.git"), "main");
}

/** The key of each fetch or clone of the server since the last question. */
function serverFetches(github: string): string[] {
  const file = path.join(github, "fetches"), lines = existsSync(file) ? readFileSync(file, "utf8").split("\n").filter(Boolean) : [];
  rmSync(file, { force: true });
  return lines;
}
