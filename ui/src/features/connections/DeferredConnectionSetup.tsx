import { useEffect, useState, type ComponentProps, type ComponentType, type ReactNode } from "react";
import { Loader2 } from "lucide-react";
import { DeferredOverlay, type DeferredNoticeProps } from "@/components/DeferredOverlay";
import type { AiConnectionCredentialStep as AiConnectionCredentialStepComponent } from "@/components/ai-connections/AiConnectionCredentialStep";
import type { AiProviderSetup as AiProviderSetupComponent } from "@/components/ai-connections/AiProviderSetup";
import { Button } from "@/components/ui/button";
import type { ConnectionSetupFlowProps } from "./ConnectionSetupFlow";

const TITLE = "connection setup";

export function SetupLoading({ label }: { label: string }) {
  return (
    <div role="status" className="flex min-h-48 items-center justify-center gap-2 text-sm text-muted-foreground">
      <Loader2 aria-hidden className="h-4 w-4 animate-spin" /> {label}
    </div>
  );
}

function SetupNotice({ title, onClose, failed = false }: DeferredNoticeProps) {
  if (!failed) return <SetupLoading label={`Loading ${title}…`} />;
  return (
    <div role="alert" className="flex min-h-48 flex-col items-center justify-center gap-4 text-center text-sm text-muted-foreground">
      <div className="space-y-1">
        <p className="font-medium text-foreground">Couldn’t load {title}</p>
        <p>Reload the page to try again.</p>
      </div>
      <div className="flex gap-2">
        <Button type="button" variant="outline" onClick={onClose}>Close</Button>
        <Button type="button" onClick={() => window.location.reload()}>Reload page</Button>
      </div>
    </div>
  );
}

/**
 * Loads a part of connection setup when it is first shown. Not `lazy`: React
 * keeps a Suspense fallback on screen for 300 ms, also when the code is there
 * after 30.
 */
function deferredSetup<Props extends { onCancel: () => void }>(
  load: () => Promise<ComponentType<Props> | undefined>,
  /** What of the part itself can be there before its code. */
  intro?: (props: Props) => ReactNode,
) {
  let loaded: ComponentType<Props> | null = null;
  function LoadedSetup(props: Props) {
    const [Setup, setSetup] = useState(() => loaded);
    const [failure, setFailure] = useState<{ error: unknown } | null>(null);
    useEffect(() => {
      if (Setup) return;
      let shown = true;
      load().then((component) => {
        // While the browser is offline, a failed import resolves with nothing (see chunk-load-recovery.ts).
        if (!component) throw new Error(`Couldn't load ${TITLE}`);
        loaded = component;
        if (shown) setSetup(() => component);
      }).catch((error: unknown) => { if (shown) setFailure({ error }); });
      return () => { shown = false; };
    }, [Setup]);
    // The overlay below reloads the page, or says that setup can't be loaded.
    if (failure) throw failure.error;
    return Setup ? <Setup {...props} /> : <>{intro?.(props)}<SetupLoading label={`Loading ${TITLE}…`} /></>;
  }
  return function DeferredSetup(props: Props) {
    return (
      <DeferredOverlay requested title={TITLE} onClose={props.onCancel} notice={SetupNotice}>
        <LoadedSetup {...props} />
      </DeferredOverlay>
    );
  };
}

/*
 * Connection setup brings the whole app catalog and many screens with it. What
 * can be on screen before a person opens setup imports it from here.
 */
const loadConnectionSetupFlow = () => import("./ConnectionSetupFlow").then((module) => module.ConnectionSetupFlow);
export const ConnectionSetupFlow = deferredSetup<ConnectionSetupFlowProps & { onCancel: () => void }>(loadConnectionSetupFlow);
/**
 * Call it when a person opens setup, so that its code comes beside the setup
 * options and not after them. A failure shows when setup itself asks for the code.
 */
export function startLoadingConnectionSetup() { void loadConnectionSetupFlow().catch(() => {}); }
export const AiConnectionCredentialStep = deferredSetup<ComponentProps<typeof AiConnectionCredentialStepComponent>>(() =>
  import("@/components/ai-connections/AiConnectionCredentialStep").then((module) => module.AiConnectionCredentialStep),
  (props) => props.renderPageIntro?.(true));
export const AiProviderSetup = deferredSetup<ComponentProps<typeof AiProviderSetupComponent>>(() =>
  import("@/components/ai-connections/AiProviderSetup").then((module) => module.AiProviderSetup));
