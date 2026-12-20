import { createRoot } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { MemoryRouter } from "react-router-dom";
import { ThemeProvider } from "@/context/ThemeContext";
import { TaskChatThreadView } from "@/components/task-chat/TaskChatThreadView";
import type { TaskChatItem } from "@/components/task-chat/task-chat-model";
import type { AskUserQuestionsInteraction } from "@/lib/issue-thread-interactions";
import "@/index.css";

const plainLabels = [
  ["Staging only", "Request logs", "Smoke checks", "Release notes"],
  ["Starter API", "Usage counters", "Saved drafts", "Email digest"],
  ["Background worker", "Retry queue", "Rate limits", "Daily summary"],
  ["Keep the default port", "Read-only mode", "Short paths", "Quiet output"],
  ["Ship on Friday (morning)", "Cost: $5", "No — wait for QA", "Use 2 retries"],
  ["Starter plan", "Audit trail", "Host 10.0.0.5", "Weekly review"],
  ["Small batch", "Manual approval", "Slack alerts", "Keep history"],
  ["East region", "Backups", "Health checks", "Status page"],
  ["Plain email replies", "One reminder", "Open links", "Keep drafts"],
  ["Single reviewer", "Line comments", "Auto-save", "Version history"],
  ["Local preview", "Fast refresh", "Clean console", "Clear errors"],
  ["Read-only token", "Scoped access", "Short expiry", "Audit log"],
  ["Beta group", "Feedback form", "Weekly call", "Shared notes"],
];

const richLabels = {
  bold: "**Approve launch**",
  link: "[Launch plan](https://example.com/launch-plan)",
  mention: "[@Maya](agent://agent-maya)",
} as const;

function receiptFor(index: number, variant: "plain" | keyof typeof richLabels): AskUserQuestionsInteraction {
  const labels = plainLabels[index % plainLabels.length]!.slice();
  if (variant !== "plain") labels[0] = richLabels[variant];
  const [first, second, third, fourth] = labels;
  return {
    id: `made-up-question-${index}`,
    companyId: "made-up-company",
    issueId: "made-up-issue",
    kind: "ask_user_questions",
    title: "Made-up launch choices",
    summary: "A made-up question card for a chat receipt check.",
    status: "answered",
    continuationPolicy: "wake_assignee",
    resolverPolicy: "anyone",
    requestedResolverPolicy: "anyone",
    effectiveResolverPolicy: "anyone",
    resolverPolicyProvenance: "inherited",
    effectiveResolverPolicySource: "requested",
    createdByAgentId: "agent-made-up",
    createdByUserId: null,
    resolvedByAgentId: null,
    resolvedByUserId: "user-made-up",
    createdAt: new Date("2026-12-20T10:00:00.000Z"),
    updatedAt: new Date("2026-12-20T10:00:00.000Z"),
    resolvedAt: new Date("2026-12-20T10:01:00.000Z"),
    payload: {
      version: 1,
      title: "Made-up launch choices",
      submitLabel: "Send answers",
      questions: [
        {
          id: "scope",
          prompt: `Which rollout scope should we use for batch ${index + 1}?`,
          selectionMode: "single",
          required: true,
          options: [
            { id: "first", label: first! },
            { id: "second", label: second! },
          ],
        },
        {
          id: "checks",
          prompt: "Which checks should run before the batch ships?",
          selectionMode: "multi",
          required: true,
          options: [
            { id: "third", label: third! },
            { id: "fourth", label: fourth! },
            { id: "extra", label: "Extra checks" },
          ],
        },
      ],
    },
    result: {
      version: 1,
      answers: [
        { questionId: "scope", optionIds: ["first"] },
        { questionId: "checks", optionIds: ["third", "fourth", "extra"] },
      ],
    },
  } as AskUserQuestionsInteraction;
}

const variants: Array<"plain" | keyof typeof richLabels> = [
  ...Array.from({ length: 13 }, () => "plain" as const),
  "bold",
  "link",
  "mention",
];

const items: TaskChatItem[] = variants.map((variant, index) => ({
  id: `made-up-receipt-${index}`,
  kind: "message",
  author: "human",
  authorName: "Made-up reviewer",
  isCurrentUser: false,
  text: "Answered 2 questions",
  timestamp: "10:01 AM",
  createdAtIso: new Date("2026-12-20T10:01:00.000Z").toISOString(),
  questionReceipt: receiptFor(index, variant),
}));

const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });

createRoot(document.getElementById("root")!).render(
  <QueryClientProvider client={client}>
    <MemoryRouter>
      <ThemeProvider>
        <main className="mx-auto flex h-dvh w-full max-w-3xl flex-col px-4 py-6">
          <TaskChatThreadView items={items} scroll={false} />
        </main>
      </ThemeProvider>
    </MemoryRouter>
  </QueryClientProvider>,
);
