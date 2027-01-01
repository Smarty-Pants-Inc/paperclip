import { describeError } from "@/api/errors";
import { Component, Suspense, useLayoutEffect, useRef, useState, type ErrorInfo, type ReactNode } from "react";
import { useLocation, useNavigate } from "@/lib/router";
import { Button } from "@/components/ui/button";
import {
  cancelPendingChunkLoadReload,
  onChunkLoadReloadAbandoned,
  reloadForChunkLoadError,
} from "@/lib/chunk-load-recovery";
import { captureBrowserException } from "@/lib/sentry";
import { PaperclipLoading } from "./AnimatedPaperclipIcon";
import { ServerAwayNotice } from "./ServerAwayNotice";

type RouteErrorBoundaryInnerProps = {
  resetKey: string;
  onReset: () => void;
  children: ReactNode;
};

type RouteErrorBoundaryState = {
  error: Error | null;
  reloading: boolean;
};

class RouteErrorBoundaryInner extends Component<RouteErrorBoundaryInnerProps, RouteErrorBoundaryState> {
  override state: RouteErrorBoundaryState = { error: null, reloading: false };
  private stopWaitingForReload: (() => void) | null = null;

  static getDerivedStateFromError(error: unknown): Partial<RouteErrorBoundaryState> {
    return { error: error instanceof Error ? error : new Error(String(error)) };
  }

  override componentDidCatch(error: unknown, info: ErrorInfo): void {
    this.stopWaiting();
    if (reloadForChunkLoadError(error)) {
      this.setState({ reloading: true });
      this.stopWaitingForReload = onChunkLoadReloadAbandoned(() => {
        this.stopWaitingForReload = null;
        this.setState({ reloading: false });
        this.report(error, info);
      });
      return;
    }
    this.report(error, info);
  }

  override componentWillUnmount(): void {
    this.cancelPendingReload();
    this.stopWaiting();
  }

  // A delayed retry must not reload a page the user has since moved to.
  private cancelPendingReload(): void {
    if (this.state.reloading) cancelPendingChunkLoadReload(this.state.error);
  }

  private stopWaiting(): void {
    this.stopWaitingForReload?.();
    this.stopWaitingForReload = null;
  }

  private report(error: unknown, info: ErrorInfo): void {
    console.error("Page render failed", { error, componentStack: info.componentStack });
    captureBrowserException(error, { boundary: "route", componentStack: info.componentStack });
  }

  override componentDidUpdate(prevProps: RouteErrorBoundaryInnerProps): void {
    // A render throw with no boundary unmounts the whole app, so navigating
    // away (back button included) can't recover without a hard refresh. We sit
    // above the routed <Outlet />, so reset whenever the route changes.
    if (this.state.error && prevProps.resetKey !== this.props.resetKey) {
      this.cancelPendingReload();
      this.stopWaiting();
      this.setState({ error: null, reloading: false });
    }
  }

  override render() {
    const { error, reloading } = this.state;
    if (!error) return this.props.children;
    if (reloading) return <ServerAwayNotice first={<PaperclipLoading className="min-h-full" />} />;

    return (
      <div className="mx-auto max-w-2xl space-y-4 px-4 py-10">
        <div>
          <h1 className="text-lg font-semibold">This page hit an error</h1>
          <p className="mt-1 text-sm text-muted-foreground">
            Something went wrong while rendering this page. You can go back and try again, or reload.
          </p>
        </div>
        <pre className="overflow-auto rounded-md border border-destructive/30 bg-destructive/10 px-3 py-2 text-xs text-destructive whitespace-pre-wrap">
          {describeError(error).body}{/* // query-error-ok: error boundary; crash diagnostics, not a query read */}
        </pre>
        <div className="flex items-center gap-2">
          <Button variant="outline" size="sm" onClick={this.props.onReset}>
            Go back
          </Button>
          <Button size="sm" onClick={() => window.location.reload()}>
            Reload page
          </Button>
        </div>
      </div>
    );
  }
}

// Suspense runs layout effects only for the branch it actually reveals.
function RouteView({ onReveal, children }: { onReveal: () => void; children: ReactNode }) {
  useLayoutEffect(onReveal, [onReveal]);
  return children;
}

export function RouteErrorBoundary({ children }: { children: ReactNode }) {
  const location = useLocation();
  const navigate = useNavigate();
  const resetKey = `${location.pathname}${location.search}`;
  const visiblePath = useRef<string | null>(null);
  const [pageKey, setPageKey] = useState(0);

  // A hidden chat keeps rendering live replies ahead of Suspense's retry. Drop it
  // when another page is loading, but keep forms mounted so Back retains edits.
  // The last requested URL may itself still be loading; use the last revealed one.
  function onLoading() {
    const from = visiblePath.current;
    if (!from || from === location.pathname || !/^\/[^/]+\/(chats|issues)\/[^/]+\/?$/i.test(from)) return;
    visiblePath.current = null;
    setPageKey(key => key + 1);
  }

  return (
    <RouteErrorBoundaryInner resetKey={resetKey} onReset={() => navigate(-1)}>
      <Suspense key={pageKey} fallback={
        <RouteView onReveal={onLoading}><PaperclipLoading className="min-h-full" /></RouteView>
      }>
        <RouteView onReveal={() => { visiblePath.current = location.pathname; }}>{children}</RouteView>
      </Suspense>
    </RouteErrorBoundaryInner>
  );
}
