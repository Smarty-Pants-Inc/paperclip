// @vitest-environment jsdom
import { flushSync } from "react-dom";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { PROVIDER_QUOTA_MONITOR_SERVICE_NAME, type Issue, type IssueComment, type IssueWorkProduct } from "@paperclipai/shared";
import { createOptimisticIssueComment } from "../lib/optimistic-issue-comments";
import { hasVisibleMonitorSurface, IssueMonitorBanner, IssueMonitorComposerStrip } from "./IssueMonitorBanner";

const at = (time: string) => new Date(`2099-01-01T${time}Z`);
const message = { authorType: "user", createdAt: at("16:38:00") } as IssueComment;
const issue = {
  status: "in_progress", monitorScheduledBy: "assignee", monitorNextCheckAt: at("18:30:00"),
} as Issue;
let container: HTMLDivElement;
let root: Root;

beforeEach(() => {
  vi.useFakeTimers({ now: at("16:41:00") });
  container = document.createElement("div");
  root = createRoot(container);
});

afterEach(() => {
  flushSync(() => root.unmount());
  vi.useRealTimers();
});

function show(props: { issue: Issue; comments: IssueComment[]; hasActiveRun?: boolean; workProducts?: IssueWorkProduct[] }) {
  const mount = hasVisibleMonitorSurface(props.issue, props.hasActiveRun);
  flushSync(() => root.render(mount ? <>
    {!props.issue.conversationAgentId && <IssueMonitorBanner {...props} />}
    <IssueMonitorComposerStrip {...props} />
  </> : null));
}

it("keeps both notices out after the turn and Check now, then restores them an hour after the message", () => {
  const comments = [message, { ...message, authorType: "agent" as const, createdAt: at("16:41:00") }];
  show({ issue, comments });
  expect(container.innerHTML).toBe("");
  expect(hasVisibleMonitorSurface(issue, false, comments)).toBe(false);

  flushSync(() => vi.advanceTimersByTime(2 * 60_000));
  show({ issue, comments, hasActiveRun: true });
  flushSync(() => vi.advanceTimersByTime(7_000));
  const checked = { ...issue, monitorAttemptCount: 2 };
  show({ issue: checked, comments });
  expect(container.innerHTML).toBe("");
  expect(hasVisibleMonitorSurface(checked, false, comments)).toBe(false);

  // No more parent renders. The hour need not land on a countdown tick.
  flushSync(() => vi.advanceTimersByTime(at("17:38:00").getTime() - Date.now() - 1));
  expect(container.innerHTML).toBe("");
  flushSync(() => vi.advanceTimersByTime(1));
  expect(hasVisibleMonitorSurface(checked, false, comments)).toBe(true);
  const notes = container.querySelectorAll('[role="note"]');
  expect(notes).toHaveLength(2);
  for (const note of notes) {
    expect(note.textContent).toContain("You can write any time");
    expect(note.textContent).toContain("The agent also checks back by itself in 52m");
  }
});

it("hides the chat strip on a pending send, not for deleted or run-authored messages", () => {
  const chat: Issue = { ...issue, id: "chat", conversationAgentId: "agent", status: "in_review" };
  const pending = createOptimisticIssueComment({ companyId: "company", issueId: chat.id, authorUserId: "person", body: "Hello" });
  let reads = 0;
  const older = Array.from({ length: 300 }, (_, i) => ({
    ...message, id: `old-${i}`,
    get createdAt() {
      if (++reads > 3 * 300) throw new Error("Repeat scan of chat history");
      return at("15:41:00");
    },
  }));
  const history = [
    ...older,
    { ...message, deletedAt: at("16:39:00") },
    { ...message, createdByRunId: "run" },
  ];
  show({ issue: chat, comments: history });
  expect(container.querySelector('[data-testid="issue-monitor-composer-strip"]')).not.toBeNull();
  show({ issue: chat, comments: [older[0], pending, ...history.slice(1)] });
  expect(container.innerHTML).toBe("");
  flushSync(() => vi.advanceTimersByTime(30_000));
  expect(container.innerHTML).toBe("");
  show({ issue: chat, comments: history });
  expect(container.textContent).toContain("You can write any time");
});

it("shows an overdue check even if the conversation is still recent", () => {
  const due = { ...issue, monitorNextCheckAt: new Date() };
  show({ issue: due, comments: [message] });
  expect(container.innerHTML).toBe("");
  flushSync(() => vi.advanceTimersByTime(60_000));
  expect(container.querySelectorAll('[role="note"]')).toHaveLength(2);
  expect(container.textContent).toContain("overdue by 1m");
  expect(hasVisibleMonitorSurface(due, false, [message])).toBe(true);
});

it("keeps requested reviews, paused checks, board bookings and provider recovery visible", () => {
  const review = { id: "pr", type: "pull_request", title: "Fix", status: "open", reviewState: "needs_board_review" } as IssueWorkProduct;
  const watching = (serviceName: string): Issue => ({
    ...issue,
    executionPolicy: {
      mode: "normal", commentRequired: true, stages: [],
      monitor: { serviceName, scheduledBy: "assignee", notes: null, nextCheckAt: at("18:30:00").toISOString() },
    },
  });
  const cases: [Issue, string, IssueWorkProduct[]][] = [
    [watching("GitHub"), "Pull request review requested", [review]],
    [{ ...issue, status: "blocked", monitorHold: "task" }, "Automatic checks paused", []],
    [{ ...issue, monitorScheduledBy: "board" }, "You can write any time", []],
    [watching(PROVIDER_QUOTA_MONITOR_SERVICE_NAME), PROVIDER_QUOTA_MONITOR_SERVICE_NAME, []],
  ];
  for (const [task, title, workProducts] of cases) {
    show({ issue: task, comments: [message], workProducts });
    expect(hasVisibleMonitorSurface(task, false, [message], workProducts.length)).toBe(true);
    const notes = container.querySelectorAll('[role="note"]');
    expect(notes).toHaveLength(2);
    for (const note of notes) expect(note.textContent).toContain(title);
  }
});

it.each([
  ["environment_provider_wait", "Waiting for the sandbox provider"],
  ["workspace_busy", "Waiting for workspace"],
  ["provider_limit_wait", "Provider usage limit"],
])("does not hide a %s retry", (scheduledRetryReason, title) => {
  const retry = { status: "in_progress", scheduledRetry: {
    status: "scheduled_retry", scheduledRetryAt: at("18:30:00").toISOString(), scheduledRetryReason,
  } } as unknown as Issue;
  show({ issue: retry, comments: [message] });
  expect(hasVisibleMonitorSurface(retry, false, [message])).toBe(true);
  expect(container.querySelector('[data-testid="issue-monitor-composer-strip"]')?.textContent).toContain(title);
});
