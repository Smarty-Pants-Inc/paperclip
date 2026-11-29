// @vitest-environment jsdom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { flushSync } from "react-dom";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import type { ExecutionProjection, IssueThreadInteraction } from "@paperclipai/shared";
import { pendingRequestConfirmationInteraction } from "@/fixtures/issueThreadInteractionFixtures";
import { UnansweredReviewProvider, type ReviewViewer } from "../UnansweredReviewHint";
import { IssueThreadInteractionCard } from "../IssueThreadInteractionCard";
import { TooltipProvider } from "../ui/tooltip";
import { ThemeProvider } from "@/context/ThemeContext";

(globalThis as typeof globalThis & { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
import { TaskChatInteractionCard } from "./TaskChatInteractionCard";

vi.mock("@/hooks/useCoordinatorWorkspaceEnabled", () => ({
  useCoordinatorWorkspaceEnabled: () => ({ enabled: false, loaded: true }),
}));
vi.mock("@/components/MarkdownEditor", () => ({ MarkdownEditor: () => null }));
vi.mock("@/lib/router", async original => ({
  ...await original<typeof import("@/lib/router")>(),
  Link: ({ to, children }: { to: string; children: React.ReactNode }) => <a href={to}>{children}</a>,
}));

const review: IssueThreadInteraction = {
  ...pendingRequestConfirmationInteraction,
  id: "review-1", title: "Review completed work", status: "pending",
  payload: { version: 1, prompt: "Review the completed work.", target: { type: "custom", key: "native_completion_review" } },
};
const decision: NonNullable<ExecutionProjection["unansweredDecision"]> = {
  interactionId: review.id, addresseeAgentId: "reviewer", refusedRunId: "refused-run",
  refusal: "native_predecessor_retirement_unproven", since: "2026-11-29T00:36:00Z",
  mayAnswer: { board: true, agentIds: ["reviewer"] },
};
const line = "This review is waiting on an agent that could not run (its sandbox did not stop cleanly). A board member can answer it here.";

describe("unanswered completion review on its task card", () => {
  let container: HTMLDivElement, root: Root;
  beforeEach(() => { container = document.createElement("div"); document.body.append(container); root = createRoot(container); });
  afterEach(() => { act(() => root.unmount()); container.remove(); });
  function render({ viewer = { board: true }, field = decision, interaction = review, classic = false }: {
    viewer?: ReviewViewer; field?: typeof decision | null; interaction?: IssueThreadInteraction; classic?: boolean;
  } = {}) {
    const execution = { unansweredDecision: field ?? undefined } as ExecutionProjection;
    act(() => flushSync(() => root.render(<QueryClientProvider client={new QueryClient()}><TooltipProvider><ThemeProvider>
      <UnansweredReviewProvider runs={[{}, { execution }, { execution }]} viewer={viewer}>
        {classic ? <IssueThreadInteractionCard interaction={interaction} /> : <>
          <TaskChatInteractionCard item={{ id: interaction.id, kind: "interaction", interaction }} showPendingRequest onReviewRequest={() => {}} />
          <TaskChatInteractionCard item={{ id: interaction.id, kind: "interaction", interaction }} presentation="takeover" />
        </>}
      </UnansweredReviewProvider>
    </ThemeProvider></TooltipProvider></QueryClientProvider>)));
  }
  it.each([false, true])("shows one quiet line attached to the review card (classic=%s)", classic => {
    render({ classic });
    expect(container.querySelectorAll("[data-unanswered-review]")).toHaveLength(1);
    expect(container.querySelector("[data-unanswered-review]")?.textContent?.trim()).toBe(line);
    if (!classic) expect(container.querySelector("[data-unanswered-review]")?.parentElement?.querySelector('[data-testid="task-chat-pending-request"]')).not.toBeNull();
  });
  it.each([{ board: false }, { board: false, agentId: "someone-else" }])("hides the line from a viewer outside the audience: %j", viewer => {
    render({ viewer }); expect(container.textContent).not.toContain("could not run");
  });
  it("shows the line to a listed agent", () => {
    render({ viewer: { board: false, agentId: "reviewer" } }); expect(container.textContent).toContain(line);
  });
  it("removes the line when the field disappears", () => {
    render(); expect(container.textContent).toContain(line);
    render({ field: null }); expect(container.textContent).not.toContain("could not run");
  });
  it.each(["accepted", "rejected", "expired", "cancelled"] as const)("removes the line on %s even with a stale field", status => {
    render({ interaction: { ...review, status } }); expect(container.textContent).not.toContain("could not run");
  });
  it.each([null, "unknown-private-code", "__proto__"])("uses safe plain fallback for %s", refusal => {
    render({ field: { ...decision, refusal } });
    expect(container.textContent).toContain("could not run (its run was refused).");
    expect(container.textContent).not.toContain("unknown-private-code");
  });
  it.each([
    ["native_session_close_unrecoverable", "its sandbox did not stop cleanly"],
    ["runner_harness_state_mismatch", "its saved session could not be resumed safely"],
    ["runner_state_identity_mismatch", "its saved session could not be resumed safely"],
    ["provider_transport_failed", "its connection to the runner failed"],
    ["native_provider_model_rejected", "its AI model was unavailable"],
  ])("translates stored %s into plain words", (refusal, reason) => {
    render({ field: { ...decision, refusal } });
    expect(container.textContent).toContain(`could not run (${reason}).`);
    expect(container.textContent).not.toContain(refusal);
  });
  it("does not infer authority from being the addressed reviewer", () => {
    render({ viewer: { board: false, agentId: "reviewer" }, field: { ...decision, mayAnswer: { board: true, agentIds: [] } } });
    expect(container.textContent).not.toContain("could not run");
  });
  it("does not attach a different card's refusal", () => {
    render({ field: { ...decision, interactionId: "other-card" } }); expect(container.textContent).not.toContain("could not run");
  });
  it("does not annotate an ordinary confirmation", () => {
    render({ interaction: { ...review, payload: { version: 1, prompt: "Confirm?" } } });
    expect(container.textContent).not.toContain("could not run");
  });
  it("adds no action to the existing controls", () => {
    render({ field: null }); const controls = [...container.querySelectorAll("button")].map(b => b.textContent);
    render(); expect([...container.querySelectorAll("button")].map(b => b.textContent)).toEqual(controls);
  });
});
