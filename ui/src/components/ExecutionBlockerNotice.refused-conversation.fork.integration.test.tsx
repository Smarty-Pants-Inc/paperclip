// @vitest-environment jsdom
// Fork: the saved conversation was refused. The card says that a short new message gets an answer, also when the provider gave
// its own technical words, and when the task's files are recovered. The page reads the task over HTTP, as it does from the server,
// with the answers a real server gave in such stops, and the page's own card draws them.
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { act } from "react";
import { createRoot } from "react-dom/client";
import { MemoryRouter } from "react-router-dom";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { issuesApi } from "@/api/issues";
import { ExecutionBlockerNotice } from "./ExecutionBlockerNotice";

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
const NEW = "Your agent couldn’t open this conversation again. Your message is saved. To get an answer, send a short new message, "
  + "for example “Go on”; it can take a few minutes. Your agent may start fresh and no longer remember what’s above. "
  + "If something there still matters, remind it.";
const stop = { intentId: null, responsibility: "system", state: "failed", nextRetryAt: null, canRetry: true, userAction: null,
  sourceRunIds: ["r"], observedRunId: "r", observedRunStatus: "failed",
  failure: { code: "native_checkpoint_resume_refused", title: "The agent's run failed", detail: "This attempt did not finish. Your message is saved." } };
const pi = { ...stop, providerFailure: { schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "startup", category: "unknown", retryability: "unknown",
  providerCode: "pi_history_checkpoint_missing", message: "pi_history_checkpoint_missing: session talk-1 has no native checkpoint, and the history store holds it; not resumed" } };
const held = (words: string, status: "recovered" | "recovering") => ({ recoveryActionId: "a", runId: "r", agentId: "g",
  cause: "native_continuation_requires_reconciliation", nextAction: words, workspaceRecovery: { status, stage: status === "recovered" ? "saving_receipts" : "saving_files", canRetry: false, message: words },
  runStatus: "failed", runError: "native_session_recovery_failed: Error: runner_remote_authority_archive_failed", canContinue: false,
  canRetry: status === "recovered", workspaceRepairRequired: false, canRecordWorkspaceRepair: false, savedMessageCount: 0 });
const tasks: Record<string, { interruption: object; executionBlocker: object | null }> = {
  plain: { interruption: stop, executionBlocker: null },
  pi: { interruption: pi, executionBlocker: null },
  recovered: { interruption: stop, executionBlocker: held("Saved work recovered. Retry continues from it.", "recovered") },
  recovering: { interruption: { ...stop, state: "working" }, executionBlocker: held("Recovering saved work…", "recovering") },
  other: { interruption: { ...stop, failure: { ...stop.failure, code: "native_event_replay_conflict" } }, executionBlocker: held("Saved work recovered. Retry continues from it.", "recovered") },
};

let server: Server, page: HTMLElement, root: ReturnType<typeof createRoot>;
beforeEach(async () => {
  server = createServer((request, response) => {
    response.setHeader("content-type", "application/json");
    response.end(JSON.stringify(tasks[new URL(request.url!, "http://server").pathname.split("/").at(-1)!] ?? null));
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const fetch = globalThis.fetch, address = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  vi.stubGlobal("fetch", (path: string, init?: RequestInit) => fetch(new URL(path, address), { method: init?.method }));
  page = document.body.appendChild(document.createElement("div"));
  root = createRoot(page);
});
afterEach(async () => {
  await act(async () => root.unmount());
  page.remove();
  vi.unstubAllGlobals();
  await new Promise(resolve => server.close(resolve));
});

async function card(name: string, conversationMode: boolean) {
  const issue = await issuesApi.get(name) as unknown as { interruption: never; executionBlocker: never };
  await act(async () => root.render(<MemoryRouter><ExecutionBlockerNotice presentation={issue.interruption} blocker={issue.executionBlocker}
    conversationMode={conversationMode} canRetry observedStatus="failed" observedErrorCode="native_checkpoint_resume_refused"
    nothingHeld={!issue.executionBlocker} onRetry={() => undefined} agentName="Ada" issueId="i" companyId="c" /></MemoryRouter>));
  return { words: page.querySelector('[role="status"]')?.textContent, all: page.textContent, retry: Boolean(page.querySelector('[data-testid="task-execution-retry"]')) };
}

for (const conversationMode of [false, true]) {
  const where = conversationMode ? "chat" : "task";
  it.each(["plain", "pi", "recovered"])(`says in a ${where} that a new message gets an answer (%s)`, async name => {
    const shown = await card(name, conversationMode);
    expect(shown.words).toBe(`${NEW}Retry`);
    expect(shown.all).not.toContain("pi_history_checkpoint");
    expect(shown.retry).toBe(true);
  });
  it.each(["recovering", "other"])(`keeps a ${where}'s own words where something else is in the way (%s)`, async name => {
    const shown = await card(name, conversationMode);
    expect(shown.all).not.toContain("couldn’t open this conversation again");
    expect(shown.all).toContain(name === "recovering" ? "Recovering saved work" : "Saved work recovered.");
  });
}
