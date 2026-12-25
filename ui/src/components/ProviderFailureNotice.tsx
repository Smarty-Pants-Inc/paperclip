import type { ReactNode } from "react";
import type { ProviderFailure } from "@paperclipai/shared";
import type { BannerTone } from "@/lib/status-colors";
import { InlineBanner } from "./InlineBanner";

const labels: Record<ProviderFailure["category"], string> = {
  rate_limit: "Rate limit reached", quota_exhausted: "Usage allowance exhausted",
  authentication: "Sign-in required", permission: "Access denied",
  model_unavailable: "Model unavailable", invalid_request: "Request rejected",
  overloaded: "Provider at capacity", timeout: "Provider timed out", unknown: "Provider error",
};

export function providerFailureTitle(failure: ProviderFailure) {
  const provider = ({ anthropic: "Claude", openai: "OpenAI", antigravity: "Google Antigravity", google: "Google", sandbox: "Sandbox provider" } as Record<string, string>)[failure.provider] ?? failure.provider;
  return `${provider}: ${labels[failure.category]}`;
}

/** Fork: a refusal of the text in the provider's own plain sentence, without a program's name or the provider's code before it.
 * Null for every other failure. */
export function providerRefusalSentence(failure: ProviderFailure) {
  if (failure.providerCode !== "provider_policy_refusal") return null;
  const sentence = failure.message.replace(/^\s*(?:Error:\s*)?(?:[a-z]+(?:_[a-z]+)+:\s*)?/, "").trim();
  return !sentence ? "The provider refused this text." : /[.!?]$/.test(sentence) ? sentence : `${sentence}.`;
}
export const WRITE_AGAIN = "Write again to go on.";

export function ProviderFailureNotice({
  failure,
  tone = "danger",
  retryingAutomatically = false,
  actions,
  children,
  className,
}: {
  failure: ProviderFailure;
  tone?: BannerTone;
  retryingAutomatically?: boolean;
  actions?: ReactNode;
  children?: ReactNode;
  className?: string;
}) {
  const refusal = providerRefusalSentence(failure);
  if (refusal) return <InlineBanner tone={tone} title={refusal} actions={actions} className={className}>{children}</InlineBanner>;
  return (
    <InlineBanner tone={tone} title={providerFailureTitle(failure)} actions={actions} className={className}>
      <div className="flex flex-col gap-2">
        <p className="whitespace-pre-wrap break-words">{failure.message}</p>
        {!retryingAutomatically ? (
          <p className="text-xs text-muted-foreground">
            {/* Provider codes and HTTP statuses stay in the run's diagnostics, not in front of people. */}
            {failure.phase === "startup" ? "Failed before work started" : "Failed during work"}
          </p>
        ) : null}
        {!retryingAutomatically && failure.requestId ? (
          <p className="font-mono text-xs text-muted-foreground">Request: {failure.requestId}</p>
        ) : null}
        {children}
      </div>
    </InlineBanner>
  );
}
