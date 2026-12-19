import { lazy, Suspense, type ComponentProps } from "react";
import { loadOptionalChunk } from "@/lib/chunk-load-recovery";
import { Button } from "./ui/button";

// Keep a missing setup chunk local to its card. The rest of the thread stays usable.
function ConnectionUnavailable() {
  return <div role="alert" className="space-y-2">
    <p>Could not load the connection request.</p>
    <Button variant="outline" size="sm" onClick={() => window.location.reload()}>Reload page</Button>
  </div>;
}

const GitRequest = lazy(() => loadOptionalChunk(() => import("./ProjectGitAuthorizationRequestCard")).then(
  (module) => ({ default: module.ProjectGitAuthorizationRequestCard }),
  () => ({ default: ConnectionUnavailable }),
));
const Intent = lazy(() => loadOptionalChunk(() => import("@/features/connections/ConnectionIntentInteractionBody")).then(
  (module) => ({ default: module.ConnectionIntentInteractionBody }),
  () => ({ default: ConnectionUnavailable }),
));

const loading = <p role="status" className="text-sm text-muted-foreground">Loading connection request…</p>;

export function ProjectGitAuthorizationRequestCard(props: ComponentProps<typeof GitRequest>) {
  return <Suspense fallback={loading}><GitRequest {...props} /></Suspense>;
}

export function ConnectionIntentInteractionBody(props: ComponentProps<typeof Intent>) {
  return <Suspense fallback={loading}><Intent {...props} /></Suspense>;
}
