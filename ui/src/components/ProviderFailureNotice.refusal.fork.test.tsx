import { renderToStaticMarkup } from "react-dom/server";
import { MemoryRouter } from "react-router-dom";
import { expect, it, vi } from "vitest";
import type { ProviderFailure, TaskInterruptionPresentation } from "@paperclipai/shared";
import { ExecutionBlockerNotice } from "./ExecutionBlockerNotice";
import { ProviderFailureNotice } from "./ProviderFailureNotice";

vi.mock("@/lib/router", async () => ({ Link: (await import("react-router-dom")).Link }));

const SENTENCE = "This content was flagged for possible cybersecurity risk. If this seems wrong, try rephrasing your request.";
const failure = (message: string, more: Partial<ProviderFailure> = {}): ProviderFailure => ({ schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "turn",
  category: "invalid_request", message, providerCode: "provider_policy_refusal", retryability: "requires_action", ...more });
const text = (html: string) => html.replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
type Shown = Partial<TaskInterruptionPresentation>;
const blocker = (providerFailure: ProviderFailure, shown: Shown = {}, more: Partial<Parameters<typeof ExecutionBlockerNotice>[0]> = {}) => text(renderToStaticMarkup(<MemoryRouter>
  <ExecutionBlockerNotice canRetry onRetry={() => {}} {...more} presentation={{ intentId: null, responsibility: "user", state: "failed", userAction: null, canRetry: false, nextRetryAt: null,
    sourceRunIds: ["run-1"], observedRunId: "run-1", providerFailure, ...shown } as unknown as TaskInterruptionPresentation} />
</MemoryRouter>));

it.each([["with the provider's code", `cyber_policy: ${SENTENCE}`], ["with the word Error too", `Error: cyber_policy: ${SENTENCE}`], ["as the sentence alone", SENTENCE]])(
  "a refusal that comes %s is the plain sentence and how to go on, and nothing before it", (_name, message) => {
    expect(blocker(failure(message))).toBe(`${SENTENCE} Write again to go on.`);
  });

it("a refusal without a full stop or without words still reads as a sentence", () => {
  expect(blocker(failure("Provider declined this request"))).toBe("Provider declined this request. Write again to go on.");
  expect(blocker(failure("cyber_policy: "))).toBe("The provider refused this text. Write again to go on.");
});

it("nobody is asked to write while the server goes on by itself, nor on the page of a run", () => {
  const scheduled = blocker(failure(`cyber_policy: ${SENTENCE}`), { state: "retry_scheduled", responsibility: "system", nextRetryAt: new Date(Date.now() + 15_000).toISOString() });
  expect(scheduled.startsWith(`${SENTENCE} `)).toBe(true);
  expect(scheduled).not.toMatch(/Write again|cyber_policy|Request rejected|problem on our side/);
  expect(text(renderToStaticMarkup(<ProviderFailureNotice failure={failure(`cyber_policy: ${SENTENCE}`)} />))).toBe(SENTENCE);
});

it.each([["a chat", { conversationMode: true }], ["a task", {}]])("%s that the refusal stopped, with a Retry offered beside it: the same sentence first", (_name, more) => {
  const shown = blocker(failure(`cyber_policy: ${SENTENCE}`), { canRetry: true }, more);
  expect(shown.startsWith(`${SENTENCE} Write again to go on.`), shown).toBe(true);
  expect(shown).not.toMatch(/cyber_policy|Request rejected|problem on our side/);
});

it("a request that was rejected for another reason reads as before", () => {
  const other = failure("The image is too large.", { provider: "openai", providerCode: "invalid_image" });
  expect(blocker(other)).toBe("OpenAI: Request rejected The image is too large. Failed during work");
});
