import { lazy, Suspense, type ComponentProps, type ReactNode } from "react";
import { Loader2 } from "lucide-react";

// Setup flows open from a click inside a card. Their code (app catalog, agent
// configuration, credential forms) is far larger than the card itself, and a chat
// waits for its cards' code before it shows. Load a flow when its card opens it.
const ConnectionSetupFlowChunk = lazy(() =>
  import("./ConnectionSetupFlow").then((module) => ({ default: module.ConnectionSetupFlow })));
const AiProviderSetupChunk = lazy(() =>
  import("@/components/ai-connections/AiProviderSetup").then((module) => ({ default: module.AiProviderSetup })));
const AiConnectionCredentialStepChunk = lazy(() =>
  import("@/components/ai-connections/AiConnectionCredentialStep").then((module) => ({ default: module.AiConnectionCredentialStep })));

function WhileLoading({ children }: { children: ReactNode }) {
  return <Suspense fallback={
    <div role="status" className="flex min-h-48 items-center justify-center gap-2 text-sm text-muted-foreground">
      <Loader2 className="h-4 w-4 animate-spin" /> Loading connection options…
    </div>
  }>{children}</Suspense>;
}

export function LazyConnectionSetupFlow(props: ComponentProps<typeof ConnectionSetupFlowChunk>) {
  return <WhileLoading><ConnectionSetupFlowChunk {...props} /></WhileLoading>;
}

export function LazyAiProviderSetup(props: ComponentProps<typeof AiProviderSetupChunk>) {
  return <WhileLoading><AiProviderSetupChunk {...props} /></WhileLoading>;
}

export function LazyAiConnectionCredentialStep(props: ComponentProps<typeof AiConnectionCredentialStepChunk>) {
  return <WhileLoading><AiConnectionCredentialStepChunk {...props} /></WhileLoading>;
}
