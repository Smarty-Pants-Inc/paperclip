import { lazy, Suspense, type ComponentProps } from "react";
import { loadOptionalChunk } from "@/lib/chunk-load-recovery";
import { Button } from "./ui/button";

// The request and its actions are synchronous. Only the setup UI can suspend.
function ConnectionUnavailable() {
  return <div role="alert" className="space-y-2">
    <p>Could not load connection setup.</p>
    <Button variant="outline" size="sm" onClick={() => window.location.reload()}>Reload page</Button>
  </div>;
}

const Provider = lazy(() => loadOptionalChunk(() => import("./ai-connections/AiProviderSetup")).then(
  (module) => ({ default: module.AiProviderSetup }),
  () => ({ default: ConnectionUnavailable }),
));
const Credentials = lazy(() => loadOptionalChunk(() => import("./ai-connections/AiConnectionCredentialStep")).then(
  (module) => ({ default: module.AiConnectionCredentialStep }),
  () => ({ default: ConnectionUnavailable }),
));

const loading = <p role="status" className="text-sm text-muted-foreground">Loading connection setup…</p>;

export function AiProviderSetup(props: ComponentProps<typeof Provider>) {
  return <Suspense fallback={loading}><Provider {...props} /></Suspense>;
}

export function AiConnectionCredentialStep(props: ComponentProps<typeof Credentials>) {
  return <Suspense fallback={loading}><Credentials {...props} /></Suspense>;
}
