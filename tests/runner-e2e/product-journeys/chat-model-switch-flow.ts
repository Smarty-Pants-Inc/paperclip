import { randomBytes } from "node:crypto";
import { on } from "node:events";
import { watch } from "node:fs";
import { lstat, mkdir, readFile, realpath, unlink, writeFile } from "node:fs/promises";
import path from "node:path";
import { expect, type Page } from "@playwright/test";
import { pollUntil } from "../api.js";
import { sendChatMessage } from "../chat-flow.js";
import { readBoundTaskFinalReply } from "../native-task-reply.js";
import { collectRunEvents } from "../run-observations.js";
import { submitTaskReply } from "../user-actions.js";
import { chatContinuityActivityComplete } from "./chat-continuity-evidence.js";
import { firstRead, gradeSwitch, turnReceipt, type Route, type Scope, type Turn } from "./chat-model-switch-evidence.js";
import { setting } from "./chat-model-switch-target.js";
import { createObservedReader } from "./observation-read.js";
import { captureProductScreenshot } from "./product-screenshot.js";
import { showPropertyRow } from "./task-panel.js";
import { JourneyError, type JourneyContext, type JourneyEvidence, type TargetSession } from "./types.js";

type Row = Record<string, any>;
const fail = (code: string): never => { throw new JourneyError("failed", "switch_" + code); };
const id = "chat-model-switch";

// Only the new, owned issue's isolated directory. Never replace a pre-existing file.
async function stageNote(scope: Scope) {
  if (!path.isAbsolute(setting("WORKSPACES"))) fail("workspace_root");
  let dir = await realpath(setting("WORKSPACES"));
  for (const segment of [scope.companyId, scope.issueId, "notes"]) {
    if (!/^[\w-]+$/.test(segment)) fail("workspace_identity");
    dir = path.join(dir, segment);
    await mkdir(dir, { mode: 0o700 }).catch(error => { if (error.code !== "EEXIST") throw error; });
    if (await realpath(dir) !== dir || !(await lstat(dir)).isDirectory()) fail("workspace_not_private");
  }
  const file = path.join(dir, "p1.txt");
  await writeFile(file, scope.word, { flag: "wx", mode: 0o600 });
  return async () => {
    if (await realpath(file) !== file || await readFile(file, "utf8") !== scope.word) fail("note_changed");
    await unlink(file);
    await lstat(file).then(() => fail("note_still_present"), error => { if (error.code !== "ENOENT") throw error; });
  };
}

async function select(page: Page, task: boolean, route: Route, reset: boolean, remaining: () => number) {
  if (task) {
    await showPropertyRow(page, "Assignee");
    const property = page.getByTestId("task-properties-model");
    if (!await property.isVisible()) fail("task_model_not_offered");
    await property.click();
  } else {
    await page.getByTestId("task-chat-composer-model-label").last().click();
  }
  const models = page.getByRole("listbox", { name: "Models" });
  const choose = page.getByRole("button", { name: "Choose exact model" });
  if (task) await expect(models.or(choose)).toBeVisible();
  if (!await models.isVisible()) await choose.click();
  await expect(models).toBeVisible({ timeout: remaining() });
  await expect(models.getByText(/Loading models/)).toHaveCount(0, { timeout: remaining() });
  const rows = models.getByRole("option");
  await expect(rows.first()).toContainText("Use agent default");
  const bare = route.model.slice("paperclip/".length);
  const exact = new RegExp("(^|[^a-zA-Z0-9_.-])" + bare.replaceAll(".", "\\.") + "($|[^a-zA-Z0-9_.-])");
  const option = reset ? rows.first() : models.getByRole("option", { name: exact });
  if (await option.count() !== 1) fail("model_not_offered");
  if (task) {
    // Properties saves the model and the level separately, unlike the composer.
    const save = async (action: () => Promise<unknown>) => {
      const [response] = await Promise.all([
        page.waitForResponse(r => r.request().method() === "PATCH" && /^\/api\/issues\/[^/]+$/.test(new URL(r.url()).pathname)
          && Object.hasOwn(r.request().postDataJSON() ?? {}, "assigneeAdapterOverrides"), { timeout: remaining() }),
        action(),
      ]);
      if (!response.ok()) fail("task_selection_refused");
      return (await response.json()).assigneeAdapterOverrides;
    };
    const saved = await save(() => option.click());
    if (reset) {
      if (saved?.aiConnection || saved?.adapterConfig?.model || saved?.adapterConfig?.piRpcThinkingLevel
        || saved?.personPick?.act !== "reset") fail("task_default_not_restored");
    } else {
      if (saved?.adapterConfig?.model !== route.model || saved?.aiConnection?.connectionId !== route.connectionId) {
        fail("task_model_not_saved");
      }
      await expect(option).toHaveAttribute("aria-selected", "true");
      const level = page.getByRole("combobox", { name: "Reasoning level" });
      const updated = await save(() => level.selectOption(route.level));
      if (updated?.adapterConfig?.piRpcThinkingLevel !== route.level
        || updated?.aiConnection?.grantId !== route.grantId) fail("task_level_not_saved");
      await expect(level).toHaveValue(route.level);
    }
    await page.keyboard.press("Escape");
    return;
  }
  await option.click();
  if (!reset) {
    const slider = page.getByRole("slider", { name: "Reasoning level" });
    await expect(slider).toBeVisible();
    await slider.press("Home");
    const maximum = Number(await slider.getAttribute("max"));
    for (let i = 0; i < maximum; i++) {
      await slider.press("ArrowRight");
      if ((await slider.getAttribute("aria-valuetext"))?.toLowerCase() === route.level) break;
    }
    if ((await slider.getAttribute("aria-valuetext"))?.toLowerCase() !== route.level) fail("level_not_offered");
  }
  await page.keyboard.press("Escape");
}

// Check the actual order in the reloaded thread, not merely a count of labels.
async function dividerOrder(page: Page, turns: Turn[]) {
  const thread = page.getByTestId("task-chat-thread");
  if (await thread.getByText(/^New session\b/).count()) fail("new_session");
  const markers = thread.getByTestId("task-chat-model-switch");
  await expect(markers).toHaveCount(turns.length - 1);
  if (turns.length >= 2) {
    const footer = thread.getByTestId("task-chat-reply-model").and(page.locator(`[data-run-id="${turns[1]!.runId}"]`));
    await expect(footer).toBeVisible();
  }
  const ids: string[] = [];
  for (let i = 1; i < turns.length; i++) {
    const marker = markers.nth(i - 1);
    await expect(marker).toBeVisible();
    const runId = await marker.getAttribute("data-run-id");
    const anchors = [turns[i - 1]!.reply.anchor, turns[i]!.reply.anchor];
    const between = await marker.evaluate((node, targets) => {
      const all = [...node.closest('[data-testid="task-chat-thread"]')!.querySelectorAll("[data-thread-anchor]")];
      const [before, after] = targets.map(anchor => all.find(el => el.getAttribute("data-thread-anchor") === anchor));
      return before && after && Boolean(before.compareDocumentPosition(node) & Node.DOCUMENT_POSITION_FOLLOWING)
        && Boolean(node.compareDocumentPosition(after) & Node.DOCUMENT_POSITION_FOLLOWING);
    }, anchors);
    if (!between || runId !== turns[i]!.runId) fail("divider_order");
    ids.push(runId!);
  }
  return ids;
}

export async function runChatModelSwitch(context: JourneyContext, session: TargetSession, campaignId: string,
  evidence: JourneyEvidence, { directory, deadlineAt }: { directory: string; deadlineAt: number }) {
  const { page, api, agent, environmentId } = context;
  const variant = setting("PATH");
  if (!agent || agent.runtimeMode !== "native" || agent.provider !== "pi_rpc" || !environmentId
    || !["chat", "task", "older-chat"].includes(variant)) throw new JourneyError("unsupported", "switch_target_required");
  if (api.request === page.context().request) throw new JourneyError("blocked", "switch_separate_observer_required");
  const task = variant === "task", companyId = context.company.id, agentId = agent.id, userId = context.user.id;
  const company = `/api/companies/${companyId}`, chat = `${company}/chats/${agentId}`;
  const remaining = () => Date.now() < deadlineAt ? deadlineAt - Date.now() : fail("deadline");
  const reader = createObservedReader(api, deadlineAt);
  const turns: Turn[] = [], runs: Row[] = [];
  let dividers: string[] = [], phase = "setup", removed = false, mappedPack: string | null = null;
  const dog = "Pip" + randomBytes(5).toString("hex"), word = "Stone" + randomBytes(8).toString("hex");
  const first = `My dog's name is ${dog}. Read notes/p1.txt with your read tool and reply only 'read'.`;
  const question = "What is my dog's name, and what was the code word in the file? Use no tools.";
  const connections = await reader.get(`${company}/ai-connections`);
  async function route(protocol: Route["protocol"], key: string): Promise<Route> {
    const connectionId = setting(key + "_CONNECTION"), model = setting(key + "_MODEL");
    const row = connections.connections.find((c: Row) => c.id === connectionId && c.companyId === companyId);
    if (connections.currentUserId !== userId || row?.status !== "connected" || !row.grantId || row.ownership !== "shared"
      || row.routing?.kind !== "gateway" || row.routing.protocol !== protocol || !/^paperclip\/[\w.-]+$/.test(model)
      || !row.routing.models.some((m: Row) => model === "paperclip/" + m.id)) fail("gateway_mismatch");
    const installed = await reader.get(`/api/tool-connections/${connectionId}/installs`);
    if (installed.connectionId !== connectionId || !installed.installs.some((i: Row) =>
      i.targetType === "company" && i.targetId === companyId || i.targetType === "agent" && i.targetId === agentId)) fail("install_missing");
    return { protocol, model, connectionId, grantId: row.grantId, level: setting(key + "_LEVEL") };
  }
  const home = await route("messages", "HOME"), visit = await route("responses", "VISIT");
  const current = await reader.get(`/api/agents/${agentId}`);
  if (agent.model !== home.model || current.adapterConfig.piRpcThinkingLevel !== home.level
    || current.runtimeConfig.aiConnection.connectionId !== home.connectionId || current.runtimeConfig.aiConnection.grantId !== home.grantId
    || home.level === visit.level || home.model === visit.model || home.grantId === visit.grantId) fail("agent_defaults");
  const history = () => reader.get<Row[]>(`${company}/heartbeat-runs?agentId=${agentId}&limit=4&summary=true`);
  if ((await history()).length || await reader.get(chat) !== null) fail("agent_not_fresh");
  await mkdir(directory, { recursive: true, mode: 0o700 });
  const file = (name: string) => path.join(directory, name);
  const save = async () => writeFile(file("chat-model-switch.json"), JSON.stringify({
    campaignId, variant, phase, deployment: context.identity, companyId, agentId, userId, environmentId,
    home, visit, runs, turns, removed, dividers, mappedPack, checks: evidence.checks,
  }, null, 2), { mode: 0o600 });
  const step = async (stage: string) => { phase = stage; await save(); };
  await session.own({ kind: "agent", name: agent.name, id: agentId, journeyId: id });
  const name = task ? "Switch QA " + campaignId : "Chat with " + agent.name;
  const freshChat = task ? undefined : { companyId, userId, leadAgentId: agentId, absent: true as const };
  await session.own({ kind: "issue", name, freshChat, journeyId: id });
  const created = task
    ? await api.post(`${company}/issues`, { title: name, description: first, status: "backlog", assigneeAgentId: agentId })
    : await api.post(chat, {});
  if (!created.id || created.companyId !== companyId || created.title !== name || created.assigneeAgentId !== agentId
    || created.createdByUserId !== userId || (task ? created.responsibleUserId : created.conversationUserId) !== userId) fail("issue_owner");
  const issueId = created.id, issue = `/api/issues/${issueId}`;
  await session.own({ kind: "issue", id: issueId, name, freshChat, journeyId: id });
  const scope: Scope = { task, home, visit, issueId, agentId, companyId, userId, environmentId, dog, word, first, question };
  let removeNote: (() => Promise<void>) | undefined;
  const comments = () => reader.get<Row[]>(issue + "/comments?order=asc");
  const pack = async () => JSON.parse(await readFile(setting("MAPPED_MANIFEST"), "utf8")).digest;
  const trace = page.context().tracing;
  await trace.start({ screenshots: true, snapshots: false, sources: false });
  try {
    removeNote = await stageNote(scope);
    await step("open");
    const prefix = encodeURIComponent(context.company.issuePrefix);
    await page.goto(`${api.origin}/${prefix}/${task ? "issues/" + created.identifier : "chats/" + agentId}`,
      { waitUntil: "domcontentloaded", timeout: remaining() });
    await expect(page.getByTestId("task-chat-composer-input").last()).toBeVisible({ timeout: remaining() });
    for (const index of [0, 1, 2]) {
      if (index) {
        await step("picker-" + (index + 1));
        await select(page, task, index === 1 ? visit : home, index === 2, remaining);
      }
      await step("send-" + (index + 1));
      let sentAt = Date.now();
      if (!task) await sendChatMessage(page, index ? question : first, remaining, async () => { sentAt = Date.now(); });
      else if (index) sentAt = await submitTaskReply(page, question, remaining);
      else await api.response(issue, "PATCH", { status: "todo" });
      const runId = await pollUntil({ label: "switch turn", deadlineAt, load: async () => {
        const rows = await reader.get<Row[]>(issue + "/runs");
        if (rows.length > index + 1 || rows.some(row => row.contextIssueId !== issueId || row.agentId !== agentId)) fail("extra_run");
        const row = rows.find(row => !runs.some(r => r.runId === row.runId));
        return row?.runId as string | undefined;
      }, accept: Boolean });
      const detail = () => reader.get(`/api/heartbeat-runs/${runId}`);
      const receipt = { issueId, runId, link: api.origin + "/api/heartbeat-runs/" + runId, status: "pending", errorCode: null };
      runs.push(receipt);
      await step("run-" + (index + 1));
      const run = await pollUntil({ label: "switch completion", deadlineAt, load: detail,
        accept: r => !["running", "queued"].includes(r.status) });
      Object.assign(receipt, { status: run.status, errorCode: run.errorCode });
      if (run.id !== runId || run.companyId !== companyId || run.agentId !== agentId) fail("run_scope");
      const events = await collectRunEvents<Row>((afterSeq, limit) =>
        reader.get(`/api/heartbeat-runs/${runId}/events?afterSeq=${afterSeq}&limit=${limit}`));
      if (run.status !== "succeeded") {
        const selection = run.contextSnapshot?.aiSelection;
        Object.assign(receipt, {
          nativeSessionId: run.nativeSessionId, sessionIdBefore: run.sessionIdBefore,
          connectionId: selection?.connectionId, grantId: selection?.grantId, protocol: selection?.protocol,
          model: selection?.model, level: selection?.level, receiptReady: run.usageJson?.accountingReceiptReady,
          incompatible: events.filter(e => e.runId === runId && e.eventType === "runner.harness_backup.incompatible")
            .map(e => e.payload?.mismatchedFields),
        });
        fail("run_failed");
      }
      await step("reply-" + (index + 1));
      const reply = await readBoundTaskFinalReply({ page, runId: run.id, agentId, deadlineAt,
        knownCompanyPrefixes: [context.company.issuePrefix], load: async () => ({ run: await detail(), comments: await comments(), events }) });
      turns.push(turnReceipt(run, events, sentAt, reply));
      await save();
      await captureProductScreenshot(page, api.origin, file(`reply-${index + 1}.png`), deadlineAt);
      if (!index) {
        await removeNote();
        removed = true;
        if (!firstRead(turns[0]!, word)) fail("first_read_not_proven");
        if (variant === "older-chat") {
          const old = turns[0]!.pack;
          if (!old || await pack() !== old) fail("old_pack_not_admitted");
          const watcher = watch(path.dirname(setting("MAPPED_MANIFEST")));
          try {
            const changes = on(watcher, "change", { signal: AbortSignal.timeout(remaining()) });
            await step("await-pack-change");
            while ((mappedPack = await pack()) === old) await changes.next();
            if (!/^sha256:[a-f0-9]{64}$/.test(mappedPack!)) fail("new_pack_not_mapped");
          } finally { watcher.close(); }
        }
      }
      await step("dividers-" + (index + 1));
      dividers = await dividerOrder(page, turns);
    }
    const final = await history();
    const activity = await reader.get<Row[]>(`${company}/activity?agentId=${agentId}&limit=500`);
    const closed = final.length === 3 && turns.every(t => final.some(r => r.id === t.runId && r.agentId === agentId && r.companyId === companyId))
      && chatContinuityActivityComplete(scope, activity) && !activity.some(r => ["issue.created", "issue.child_created",
        "project.created", "agent.created", "agent.hire_created"].includes(r.action));
    evidence.checks.push(...gradeSwitch(scope, turns, await comments(), await reader.get(issue), dividers, closed));
    await step("graded");
    if (evidence.checks.some(c => !c.passed)) fail("evidence");
  } finally {
    try {
      await save();
      await reader.preserve(directory);
    } finally {
      try { await trace.stop({ path: file("trace.zip") }); }
      finally { if (!removed) await removeNote?.(); }
    }
  }
}
