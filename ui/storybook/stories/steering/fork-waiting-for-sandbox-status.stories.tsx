import { useState } from "react";
import type { Meta, StoryObj } from "@storybook/react-vite";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import type { IssueComment } from "@paperclipai/shared";
import type { LiveRunForIssue } from "@/api/heartbeats";
import { TaskChatThread } from "@/components/TaskChatThread";
import { queryKeys } from "@/lib/queryKeys";
import { storybookAgentMap, storybookAuthSession } from "../../fixtures/paperclipData";

// Fork-only: the real live status line while a plugin provider waits for a clean sandbox.
const issueId = "issue-waiting-sandbox", companyId = "company-storybook", agentId = "agent-codex", viewer = "user-board";
const runId = "run-waiting-sandbox";

if (typeof window !== "undefined") {
  const fixtureWindow = window as typeof window & { __waitingSandboxFetch?: boolean };
  if (!fixtureWindow.__waitingSandboxFetch) {
    fixtureWindow.__waitingSandboxFetch = true;
    const next = window.fetch.bind(window);
    window.fetch = async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = new URL(typeof input === "string" ? input : input instanceof URL ? input.href : input.url, window.location.origin);
      if (url.pathname === `/api/heartbeat-runs/${runId}/events`) return Response.json([]);
      if (url.pathname === `/api/heartbeat-runs/${runId}/log`) return Response.json({ runId, store: "local_file", logRef: runId, content: "", nextOffset: 0 });
      if (url.pathname === `/api/issues/${issueId}/pending-questions`) return Response.json([]);
      if (url.pathname === `/api/issues/${issueId}/chat-handoffs` || url.pathname === `/api/issues/${issueId}/decision-receipts`) {
        return Response.json({ items: [], nextCursor: null });
      }
      return next(input, init);
    };
  }
}

const anchor = Date.now();
const at = (seconds: number) => new Date(anchor + seconds * 1000);

function comment(id: string, body: string, seconds: number, agent = false): IssueComment {
  return { id, companyId, issueId, body, authorType: agent ? "agent" : "user", authorAgentId: agent ? agentId : null,
    authorUserId: agent ? null : viewer, presentation: null, metadata: null, createdAt: at(seconds), updatedAt: at(seconds) };
}

const comments = [
  comment("ask-1", "Run the test suite on a clean box and tell me what fails.", -45),
];

const liveRun: LiveRunForIssue = {
  id: runId, status: "running", runtimeMode: "native", invocationSource: "on_demand", triggerDetail: null,
  contextCommentId: "ask-1", startedAt: at(-20).toISOString(), finishedAt: null, createdAt: at(-21).toISOString(),
  agentId, agentName: storybookAgentMap.get(agentId)!.name, adapterType: "paperclip_runner",
  startupStage: "waiting_for_sandbox", startupSessionResumed: false,
};

function WaitingForSandboxThread() {
  const [client] = useState(() => {
    const query = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } });
    query.setQueryData(queryKeys.auth.session, storybookAuthSession);
    query.setQueryData([...queryKeys.issues.documents(issueId), "plan"], null);
    return query;
  });
  return <QueryClientProvider client={client}><div className="flex h-screen flex-col bg-background text-foreground">
    <TaskChatThread issueId={issueId} companyId={companyId} issueStatus="in_progress" currentUserId={viewer}
      conversationMode chatSteeringDisposition="available" onInterruptQueued={async () => {}}
      comments={comments} agentMap={storybookAgentMap} issueAssigneeAgentId={agentId}
      liveRuns={[liveRun]} activeRun={{ ...liveRun, runModel: null }}
      enableLiveTranscriptPolling={false} onAdd={async () => {}} onCancelRun={async () => {}}
      threadHeader={<div className="p-4"><h1 className="text-xl font-semibold">CodexCoder</h1></div>} />
  </div></QueryClientProvider>;
}

const meta = {
  id: "fork-waiting-for-sandbox-status",
  title: "Tasks and conversations/Steering and queued messages/Surfaces/Waiting for a clean sandbox",
  component: WaitingForSandboxThread,
  parameters: {
    layout: "fullscreen",
    docs: { description: { component: "The production Agent Chat thread while a run waits for its clean sandbox. The live line says “Waiting for a clean sandbox” instead of “Waking up”. Fixture data; nothing reaches a server." } },
    paperclip: {
      capabilities: ["steering/queue"],
      status: "current",
      implementation: "production",
      boundary: "fixtures",
      notes: "Fork-only screenshot story for the waiting_for_sandbox startup stage at desktop and phone widths.",
    },
  },
  render: () => <WaitingForSandboxThread />,
} satisfies Meta<typeof WaitingForSandboxThread>;
export default meta;
type Story = StoryObj<typeof meta>;

export const WaitingForSandbox: Story = {};
