import { useState } from "react";
import type { Meta, StoryObj } from "@storybook/react-vite";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import type { IssueComment, IssueQueuedCommentQueue } from "@paperclipai/shared";
import type { LiveRunForIssue } from "@/api/heartbeats";
import { TaskChatThread } from "@/components/TaskChatThread";
import { queryKeys } from "@/lib/queryKeys";
import { storybookAgentMap, storybookAuthSession } from "../../fixtures/paperclipData";

// Fork-only: the real thread's composer stack while a reply runs, with its status line and the queued messages.
const issueId = "issue-status-line-queue", companyId = "company-storybook", agentId = "agent-codex", viewer = "user-board";
const runId = "run-status-line-live";

// The live run's own reads (its events and log) and this conversation's own reads are not in the shared Storybook
// fixtures. Answer them, for this run and issue only: one progress note and a tool call from the reply so far.
const liveEvents = [{
  id: 1, seq: 1, runId, companyId, agentId: "agent-codex", createdAt: "2026-12-17T07:59:30Z", eventType: "item.completed",
  stream: null, level: null, color: null, message: null,
  payload: { prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1, runId, eventType: "item.completed", itemId: "progress-1",
    emittedAt: "2026-12-17T07:59:30Z", payload: { kind: "agentMessage", channel: "commentary", text: "Pulling last month's signup funnel to rank the three fixes." } } },
}, {
  id: 2, seq: 2, runId, companyId, agentId: "agent-codex", createdAt: "2026-12-17T07:59:41Z", eventType: "item.started",
  stream: null, level: null, color: null, message: null,
  payload: { prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1, runId, eventType: "item.started", itemId: "tool-1",
    emittedAt: "2026-12-17T07:59:41Z", payload: { type: "tool_use", name: "Call API", input: { operationId: "GET /api/signup-funnel" } } } },
}];
if (typeof window !== "undefined") {
  const fixtureWindow = window as typeof window & { __statusLineQueueFetch?: boolean };
  if (!fixtureWindow.__statusLineQueueFetch) {
    fixtureWindow.__statusLineQueueFetch = true;
    const next = window.fetch.bind(window);
    window.fetch = async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = new URL(typeof input === "string" ? input : input instanceof URL ? input.href : input.url, window.location.origin);
      if (url.pathname === `/api/heartbeat-runs/${runId}/events`) return Response.json(Number(url.searchParams.get("afterSeq") ?? 0) > 0 ? [] : liveEvents);
      if (url.pathname === `/api/heartbeat-runs/${runId}/log`) return Response.json({ runId, store: "local_file", logRef: runId, content: "", nextOffset: 0 });
      // Agent Chat's own reads for this conversation: nothing pending, decided or handed off.
      if (url.pathname === `/api/issues/${issueId}/pending-questions`) return Response.json([]);
      if (url.pathname === `/api/issues/${issueId}/chat-handoffs` || url.pathname === `/api/issues/${issueId}/decision-receipts`) {
        return Response.json({ items: [], nextCursor: null });
      }
      return next(input, init);
    };
  }
}
const at = (seconds: number) => new Date(Date.parse("2026-12-17T08:00:00Z") + seconds * 1000);

function comment(id: string, body: string, seconds: number, agent = false): IssueComment {
  return { id, companyId, issueId, body, authorType: agent ? "agent" : "user", authorAgentId: agent ? agentId : null,
    authorUserId: agent ? null : viewer, presentation: null, metadata: null, createdAt: at(seconds), updatedAt: at(seconds) };
}

const history = [
  comment("ask-1", "Audit the onboarding flow and tell me what is slowing people down.", -300),
  comment("reply-1", "The biggest drop is at email verification: about a third of new people never confirm. The second is the workspace step, which asks for a name before showing anything.", -240, true),
  comment("ask-2", "Draft the fix list for the top three, with owners.", -60),
];
const queued = [
  comment("queued-1", "Also check whether the verification email lands in spam for Outlook.", 20),
  comment("queued-2", "And keep the list to one page.", 31),
];
const liveRun: LiveRunForIssue = {
  id: runId, status: "running", runtimeMode: "native", invocationSource: "on_demand", triggerDetail: null,
  contextCommentId: "ask-2", startedAt: at(-58).toISOString(), finishedAt: null, createdAt: at(-59).toISOString(),
  agentId, agentName: storybookAgentMap.get(agentId)!.name, adapterType: "paperclip_runner",
};
const queue = (entries: IssueComment[]): IssueQueuedCommentQueue => ({
  issueId, queueId: entries.length ? "wake-queued" : null, state: "deferred", targetRunId: liveRun.id, revision: `revision-${entries.length}`,
  protocol: "paperclip_runner_v1", steeringDisposition: "available",
  entries: entries.map((entry, position) => ({ comment: entry, position, canEdit: true, canDiscard: true })),
});

function StatusLineAndQueue({ queuedCount = 2 }: { queuedCount?: 0 | 2 }) {
  const [client] = useState(() => {
    const query = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } });
    query.setQueryData(queryKeys.auth.session, storybookAuthSession);
    query.setQueryData([...queryKeys.issues.documents(issueId), "plan"], null);
    return query;
  });
  const waiting = queued.slice(0, queuedCount);
  return <QueryClientProvider client={client}><div className="flex h-screen flex-col bg-background text-foreground">
    <TaskChatThread issueId={issueId} companyId={companyId} issueStatus="in_progress" currentUserId={viewer}
      conversationMode chatSteeringDisposition="available" onInterruptQueued={async () => {}}
      comments={[...history, ...waiting]} agentMap={storybookAgentMap} issueAssigneeAgentId={agentId}
      liveRuns={[liveRun]} activeRun={{ ...liveRun, runModel: null }} queuedCommentQueue={waiting.length ? queue(waiting) : null}
      enableLiveTranscriptPolling={false} onAdd={async () => {}} onCancelRun={async () => {}}
      onEditQueuedComment={async () => {}} onReorderQueuedComments={async () => {}} onSteerQueuedComment={async () => {}}
      onDiscardQueuedComment={async () => {}} queuedMessageAutoSteerDelayMs={null}
      threadHeader={<div className="p-4"><h1 className="text-xl font-semibold">CodexCoder</h1></div>} />
  </div></QueryClientProvider>;
}

const meta = {
  id: "steering-status-line-and-queue",
  title: "Tasks and conversations/Steering and queued messages/Surfaces/Status line and queued messages",
  component: StatusLineAndQueue,
  parameters: {
    layout: "fullscreen",
    docs: { description: { component: "The production Agent Chat thread while a reply runs a tool: its status line (the agent, the live word and the clock) and the messages queued for that reply, above the composer. Fixture data; the live run is static and nothing reaches a server." } },
    paperclip: {
      "capabilities": [
        "steering/queue",
        "steering/steer"
      ],
      "status": "current",
      "implementation": "production",
      "boundary": "fixtures",
      "notes": "Fork-only. A static running Runner reply using a tool, with two plain Sends queued for it, and the same reply with none."
    },
  },
  render: args => <StatusLineAndQueue key={JSON.stringify(args)} {...args} />,
} satisfies Meta<typeof StatusLineAndQueue>;
export default meta;
type Story = StoryObj<typeof meta>;

export const TwoQueued: Story = { args: { queuedCount: 2 } };
export const EmptyQueue: Story = { args: { queuedCount: 0 } };
