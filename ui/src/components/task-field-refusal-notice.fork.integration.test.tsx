// @vitest-environment jsdom
// Fork-only: a task-field refusal is written by the recovery notice builder as a system-owned
// "Message not sent" system notice. The task thread must still draw it exactly once, so the
// person sees why their message was not sent and which field to change.
// Caught-RED exception for this mocked UI case: this fork has no browser runner for the thread
// component, so transcript/router hooks are mocked to mount the real TaskChatThread. The server
// refusal path is covered black-box on embedded PostgreSQL through the real comment, queue and
// retry routes in server/src/services/native-runtime/pi-refused-comment-discard.fork.integration.test.ts.
import type { ComponentProps } from "react";
import { flushSync } from "react-dom";
import { createRoot, type Root } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { TooltipProvider } from "@/components/ui/tooltip";
import { ThemeProvider } from "@/context/ThemeContext";
import { TaskChatThread } from "./TaskChatThread";

type ChatProps = ComponentProps<typeof TaskChatThread>;

vi.mock("@/components/transcript/useLiveRunTranscripts", () => ({
  useLiveRunTranscripts: () => ({
    transcriptByRun: new Map(),
    errorsByRun: new Map(),
    catchingUpRunIds: new Set(),
    incompleteRunIds: new Set(),
    isInitialHydrating: false,
    hydratedRunIds: new Set(),
    truncatedRunIds: new Set(),
    retry() {},
  }),
}));
vi.mock("@/components/transcript/useNativeRunTranscripts", () => ({
  useNativeRunTranscripts: () => ({
    transcriptByRun: new Map(),
    activityLabelByRun: new Map(),
    errorsByRun: new Map(),
    catchingUpRunIds: new Set(),
    isInitialHydrating: false,
    hydratedRunIds: new Set(),
    terminalHydratedRunIds: new Set(),
    retry() {},
  }),
}));
vi.mock("@/hooks/useCoordinatorWorkspaceEnabled", () => ({
  useCoordinatorWorkspaceEnabled: () => ({ enabled: false, loaded: true }),
}));
vi.mock("@/context/SidebarContext", () => ({ useSidebar: () => ({ isMobile: false }) }));
vi.mock("@/hooks/useIssuePlanDocument", () => ({ useIssuePlanDocument: () => ({ data: null }) }));
vi.mock("@/hooks/useStreamlinedUiEnabled", () => ({
  useStreamlinedUiEnabled: () => ({ enabled: true, loaded: true }),
}));
vi.mock("@/lib/router", () => ({
  useLocation: () => ({ pathname: "/issues/issue", hash: "", search: "", key: "test", state: null }),
  Link: ({ to, ...props }: { to: string } & ComponentProps<"a">) => <a href={to} {...props} />,
}));

const FIELD_PATH = "paperclipWake.executionContinuation.issueId";
const RUN_ID = "11111111-1111-4111-8111-111111111111";

/** The notice `buildStrandedRecoveryEscalationNotice` writes for a task-field refusal. */
function taskFieldRefusalComment(): NonNullable<ChatProps["comments"]>[number] {
  return {
    id: "comment-task-field-refusal",
    companyId: "company-1",
    issueId: "issue-1",
    authorType: "system",
    authorAgentId: null,
    authorUserId: null,
    body: `The task field ${FIELD_PATH} matches a registered secret. Change the source of the conflicting value. Editing the message alone will not help.`,
    presentation: {
      kind: "system_notice",
      tone: "danger",
      title: "Message not sent",
      detailsDefaultOpen: false,
    },
    metadata: {
      version: 1,
      recoveryResponsibility: "system",
      sourceRunId: RUN_ID,
      sections: [
        {
          title: "Recovery",
          rows: [
            { type: "key_value", label: "Recovery action", value: "22222222-2222-4222-8222-222222222222" },
            { type: "key_value", label: "Recovery owner", value: "Waiting for you" },
            { type: "key_value", label: "Next action", value: `The task field ${FIELD_PATH} matches a registered secret. Change the source of the conflicting value. Editing the message alone will not help.` },
          ],
        },
        {
          title: "Run evidence",
          rows: [
            { type: "run_link", label: "Source run", runId: RUN_ID, agentId: "agent-1", title: "failed" },
            { type: "key_value", label: "Failure code", value: "setup_failed" },
          ],
        },
      ],
    },
    clientRequestId: `unmaskable-task-field:${RUN_ID}`,
    createdAt: new Date("2026-12-21T09:00:00Z"),
    updatedAt: new Date("2026-12-21T09:00:00Z"),
  } as NonNullable<ChatProps["comments"]>[number];
}

let container: HTMLDivElement;
let root: Root;
let client: QueryClient;

beforeEach(() => {
  localStorage.clear();
  container = document.createElement("div");
  document.body.append(container);
  root = createRoot(container);
  client = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } });
});

afterEach(() => {
  flushSync(() => root.unmount());
  client.clear();
  container.remove();
  localStorage.clear();
});

function renderThread(comments: NonNullable<ChatProps["comments"]>) {
  flushSync(() => root.render(
    <QueryClientProvider client={client}>
      <ThemeProvider><TooltipProvider>
        <TaskChatThread comments={comments} onAdd={async () => {}} issueStatus="in_progress" />
      </TooltipProvider></ThemeProvider>
    </QueryClientProvider>,
  ));
}

describe("a task-field refusal notice in the task thread", () => {
  it("shows the notice exactly once", () => {
    renderThread([taskFieldRefusalComment()]);
    const notices = [...container.querySelectorAll('[data-testid="task-chat-system-notice"]')];
    expect(notices, "the task-field refusal notice is visible").toHaveLength(1);
    expect(notices[0]!.textContent).toContain("Message not sent");
    const toggle = notices[0]!.querySelector<HTMLButtonElement>("button[aria-expanded]");
    expect(toggle).not.toBeNull();
    flushSync(() => toggle!.click());
    expect(notices[0]!.textContent).toContain(FIELD_PATH);
  });
});
