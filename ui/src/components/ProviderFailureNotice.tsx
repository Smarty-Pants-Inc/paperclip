import type { ReactNode } from "react";
import type { ProviderFailure } from "@paperclipai/shared";
import { InlineBanner } from "./InlineBanner";

const labels: Record<ProviderFailure["category"], string> = {
  rate_limit: "Rate limit reached", quota_exhausted: "Usage allowance exhausted",
  authentication: "Authentication failed", permission: "Access denied",
  model_unavailable: "Model unavailable", invalid_request: "Request rejected",
  overloaded: "Provider at capacity", timeout: "Provider timed out", unknown: "Provider error",
};

export function providerFailureTitle(failure: ProviderFailure) {
  const provider = ({ anthropic: "Claude", openai: "OpenAI", sandbox: "Sandbox provider" } as Record<string, string>)[failure.provider] ?? failure.provider;
  return `${provider}: ${labels[failure.category]}`;
}

export function ProviderFailureNotice({ failure, actions, children, className }: {
  failure: ProviderFailure; actions?: ReactNode; children?: ReactNode; className?: string;
}) {
<<<<<<< 75249ccb2638a4a4f5556a49d00b2acfa172fdd1
=======
  const provider = ({ anthropic: "Claude", openai: "OpenAI", antigravity: "Google Antigravity", google: "Google", sandbox: "Sandbox provider" } as Record<string, string>)[failure.provider] ?? failure.provider;
>>>>>>> 6678554a5acc0ff9a0c4b412acbab1c5586afec5
  return (
    <InlineBanner tone="danger" title={providerFailureTitle(failure)} actions={actions} className={className}>
      <div className="flex flex-col gap-2">
        <p className="whitespace-pre-wrap break-words">{failure.message}</p>
        <p className="text-xs text-muted-foreground">
          {/* Provider codes and HTTP statuses stay in the run's diagnostics, not in front of people. */}
          {failure.phase === "startup" ? "Failed before work started" : "Failed during work"}
        </p>
        {failure.requestId && <p className="font-mono text-xs text-muted-foreground">Request: {failure.requestId}</p>}
        {children}
      </div>
    </InlineBanner>
  );
}
