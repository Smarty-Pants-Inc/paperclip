import { lazy, Suspense, type ComponentType } from "react";
import { Loader2 } from "lucide-react";
import { Button } from "@/components/ui/button";
import { onChunkLoadReloadAbandoned, readChunkLoadRecoveryOutcome } from "@/lib/chunk-load-recovery";
import { catalogSummary } from "@/lib/catalog-summary";
import { captureBrowserException } from "@/lib/sentry";
import { StepHeader } from "./ConnectionSetupHeader";
import type { ConnectionSetupFlowProps } from "./ConnectionSetupFlow";

type SetupControls = Pick<ConnectionSetupFlowProps, "serviceSlug" | "onCancel">;

function SetupNotice({ serviceSlug, onCancel, failed }: SetupControls & { failed?: boolean }) {
  const app = serviceSlug && catalogSummary.definitions.find(({ slug }) => slug === serviceSlug);
  return (
    <div className="flex flex-col">
      {app && <StepHeader
        step="setup" labels={[]} activeIndex={0}
        appIdentity={{ name: app.name, logoUrl: null }}
        subtitle={app.automaticSignIn ? "Secure sign-in" : undefined}
        onCancel={failed ? undefined : onCancel}
      />}
      <div className="flex min-h-48 flex-1 flex-col items-center justify-center gap-4 text-sm text-muted-foreground">
        {failed ? (
          <div role="alert" className="space-y-1 text-center">
            <p className="font-medium text-foreground">Couldn't load connection setup</p>
            <p>Reload the page to try again.</p>
          </div>
        ) : (
          <span role="status" className="flex items-center gap-2">
            <Loader2 aria-hidden className="size-4 animate-spin" /> Loading connection setup…
          </span>
        )}
        {(failed || !app) && <div className="flex gap-2">
          {onCancel && <Button type="button" variant="outline" onClick={onCancel}>{failed ? "Close" : "Cancel"}</Button>}
          {failed && <Button type="button" onClick={() => window.location.reload()}>Reload page</Button>}
        </div>}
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
      return { default: (props: Props) => <SetupNotice serviceSlug={props.serviceSlug} onCancel={props.onCancel} failed /> };
    },
  ));
  return function DeferredSetup(props: Props) {
    return (
      <Suspense fallback={<SetupNotice serviceSlug={props.serviceSlug} onCancel={props.onCancel} />}>
        <Setup {...props} />
      </Suspense>
    );
  };
}

export const ConnectionSetupFlow = deferredSetup<ConnectionSetupFlowProps>(() =>
  import("./ConnectionSetupFlow").then((module) => module.ConnectionSetupFlow),
);
export const AiProviderSetup = deferredSetup(() =>
  import("@/components/ai-connections/AiProviderSetup").then((module) => module.AiProviderSetup),
);
