import type { ReactNode } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import type { Issue } from "@paperclipai/shared";
import { expect, it, vi } from "vitest";
import { waitingRun } from "@/fixtures/modelWait";
import { collectLiveIssueIds, issueWaitingOf } from "@/lib/liveIssueIds";
import { InboxIssueMetaLeading } from "./IssueColumns";
import { IssueRow } from "./IssueRow";
import { KanbanBoard } from "./KanbanBoard";

vi.mock("@/lib/router", () => ({ Link: ({ children }: { children: ReactNode }) => <a>{children}</a> }));

const issue = { id: "task", identifier: "T-1", title: "Review", status: "todo" } as Issue;
const run = waitingRun(issue.id);
const liveIssueIds = collectLiveIssueIds([run]);

it.each(["task", "legacy"] as const)("explains a model wait in the %s inbox row without hovering", (presentation) => {
  const waiting = issueWaitingOf(liveIssueIds, issue.id);
  const meta = <InboxIssueMetaLeading issue={issue} isLive waiting={waiting} />;
  const row = renderToStaticMarkup(<IssueRow issue={issue} presentation={presentation} stableLayout
    metadataWithTitle={Boolean(waiting?.modelWait)} metadata={meta} desktopMetaLeading={meta} />);
  expect(row).not.toContain('data-slot="task-row-metadata"');
  expect(row).toContain(">Waiting for a free place on Claude<");
  expect(row).toContain('title="This task waits for a free place on Claude."');
});

it.each([true, false])("explains a model wait on a board card (compact=%s)", (compactCards) => {
  const card = renderToStaticMarkup(<KanbanBoard issues={[issue]} liveIssueIds={liveIssueIds}
    compactCards={compactCards} onUpdateIssue={vi.fn()} />);
  expect(card).toContain(">Waiting for a free place on Claude<");
  expect(card).not.toContain("Live");
});

it("keeps an agent named Claude distinct from a model wait", () => {
  const agentQueue = { agentId: run.agentId, agentName: "Claude", maxConcurrentRuns: 1, runningCount: 1, position: 1, queuedCount: 2 };
  const ids = collectLiveIssueIds([{ ...run, execution: { ...run.execution!, cause: "agent_at_capacity", nextAction: null, agentQueue } }]);
  const row = renderToStaticMarkup(<InboxIssueMetaLeading issue={issue} isLive waiting={issueWaitingOf(ids, issue.id)} />);
  expect(row).toContain("Waiting for Claude · 1 slot max · 1 of 2 in line");
  expect(row).not.toContain("free place");
});

it("keeps the board card live when another run has started", () => {
  const ids = collectLiveIssueIds([run, { ...run, id: "other", status: "running", execution: null }]);
  const card = renderToStaticMarkup(<KanbanBoard issues={[issue]} liveIssueIds={ids} compactCards onUpdateIssue={vi.fn()} />);
  expect(card).toContain("Live");
  expect(card).not.toContain("free place");
});
