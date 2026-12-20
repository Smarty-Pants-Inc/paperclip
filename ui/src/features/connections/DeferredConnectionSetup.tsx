import { lazy, Suspense, type ComponentType } from "react";
import { Loader2 } from "lucide-react";
import { Button } from "@/components/ui/button";
import { onChunkLoadReloadAbandoned, readChunkLoadRecoveryOutcome } from "@/lib/chunk-load-recovery";
import { captureBrowserException } from "@/lib/sentry";
import type { ConnectionSetupFlowProps } from "./ConnectionSetupFlow";

type SetupControls = { onCancel?: () => void };

function SetupNotice({ onCancel, failed }: SetupControls & { failed?: boolean }) {
  return (
    <div className="flex min-h-48 flex-col items-center justify-center gap-4 text-sm text-muted-foreground">
      {failed ? (
        <div role="alert" className="space-y-1 text-center">
          <p className="font-medium text-foreground">Couldn't load connection setup</p>
          <p>Retry reloads the page. Open setup again to continue.</p>
        </div>
      ) : (
        <span role="status" className="flex items-center gap-2">
          <Loader2 aria-hidden className="size-4 animate-spin" /> Loading connection setup…
        </span>
      )}
      <div className="flex gap-2">
        {onCancel && <Button type="button" variant="outline" onClick={onCancel}>{failed ? "Close" : "Cancel"}</Button>}
        {failed && <Button type="button" onClick={() => window.location.reload()}>Retry</Button>}
      </div>
    </div>
  );
}

// Keep the request card and conversation mounted while only the opened
// setup surface waits for the connector catalog.
function deferredSetup<Props extends SetupControls>(load: () => Promise<ComponentType<Props>>) {
  const Setup = lazy(() => load().then(
    (component) => ({ default: component }),
    async (error: unknown) => {
      // The app already handles stale chunks during rollouts. Do not show
      // a second recovery action while a reload is pending.
      if (readChunkLoadRecoveryOutcome(error) === "reload_pending") {
        await new Promise<void>((resolve) => onChunkLoadReloadAbandoned(resolve));
      }
      captureBrowserException(error, { boundary: "overlay" });
      return { default: (props: Props) => <SetupNotice onCancel={props.onCancel} failed /> };
    },
  ));
  return function DeferredSetup(props: Props) {
    return <Suspense fallback={<SetupNotice onCancel={props.onCancel} />}><Setup {...props} /></Suspense>;
  };
}

export const ConnectionSetupFlow = deferredSetup<ConnectionSetupFlowProps>(() =>
  import("./ConnectionSetupFlow").then((module) => module.ConnectionSetupFlow),
);
export const AiProviderSetup = deferredSetup(() =>
  import("@/components/ai-connections/AiProviderSetup").then((module) => module.AiProviderSetup),
);
