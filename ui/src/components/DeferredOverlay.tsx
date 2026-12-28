import { Component, Suspense, useState, type ComponentType, type ErrorInfo, type ReactNode } from "react";
import { cancelPendingChunkLoadReload, isChunkLoadError, onChunkLoadReloadAbandoned, reloadForChunkLoadError } from "../lib/chunk-load-recovery";
import { captureBrowserException } from "../lib/sentry";
import { PaperclipLoading } from "./AnimatedPaperclipIcon";
import { Button } from "./ui/button";
import { Dialog, DialogContent, DialogTitle } from "./ui/dialog";

export interface DeferredNoticeProps {
  title: string;
  onClose: () => void;
  failed?: boolean;
}

interface DeferredOverlayProps {
  requested: boolean;
  title: string;
  onClose: () => void;
  /** Shown while the code loads and when it can't. The default opens a window of its own. */
  notice?: ComponentType<DeferredNoticeProps>;
  children: ReactNode;
}

function OverlayNotice({ title, onClose, failed = false }: DeferredNoticeProps) {
  return <Dialog open onOpenChange={(open) => { if (!open) onClose(); }}>
    <DialogContent showCloseButton={false} aria-describedby={undefined}>
      <DialogTitle>{failed ? `Couldn't open ${title.toLowerCase()}` : `Loading ${title.toLowerCase()}…`}</DialogTitle>
      {failed
        ? <p className="text-sm text-muted-foreground">Close this window to keep working. Reload the page before trying again.</p>
        : <PaperclipLoading className="min-h-0" />}
      <div className="flex justify-end"><Button variant="outline" onClick={onClose}>{failed ? "Close" : "Cancel"}</Button></div>
    </DialogContent>
  </Dialog>;
}

class OverlayErrorBoundary extends Component<DeferredOverlayProps, { failed: boolean; reloading: boolean }> {
  state = { failed: false, reloading: false };
  // Fork: the window's own code could not be loaded. The page reloads itself once the server answers, but only while the person
  // still has the window open. Opened again, it tries again.
  private missing: Error | null = null;
  private stopWaitingForReload: (() => void) | null = null;
  static getDerivedStateFromError() { return { failed: true }; }
  componentDidCatch(error: Error, info: ErrorInfo) {
    this.missing = isChunkLoadError(error) ? error : null;
    const report = () => captureBrowserException(error, { boundary: "overlay", componentStack: info.componentStack });
    if (!this.props.requested || !reloadForChunkLoadError(error)) { report(); return; }
    this.setState({ reloading: true });
    this.stopWaitingForReload = onChunkLoadReloadAbandoned(() => { this.stopWaitingForReload = null; this.setState({ reloading: false }); report(); });
  }
  componentDidUpdate(before: DeferredOverlayProps) {
    if (!this.missing || before.requested === this.props.requested) return;
    if (!this.props.requested) this.giveUpReload();
    this.setState({ failed: !this.props.requested, reloading: false });
  }
  componentWillUnmount() { this.giveUpReload(); }
  private giveUpReload() {
    if (!this.state.reloading) return;
    this.stopWaitingForReload?.();
    this.stopWaitingForReload = null;
    cancelPendingChunkLoadReload(this.missing);
  }
  render() {
    if (!this.state.failed) return this.props.children;
    if (!this.props.requested) return null;
    const { notice: Notice = OverlayNotice, title, onClose } = this.props;
    return <Notice title={title} onClose={onClose} failed={!this.state.reloading} />;
  }
}

export function DeferredOverlay({ requested, title, onClose, notice: Notice = OverlayNotice, children }: DeferredOverlayProps) {
  const [activated, setActivated] = useState(requested);
  if (requested && !activated) setActivated(true);
  if (!requested && !activated) return null;
  return <OverlayErrorBoundary requested={requested} title={title} onClose={onClose} notice={Notice}>
    <Suspense fallback={requested ? <Notice title={title} onClose={onClose} /> : null}>{children}</Suspense>
  </OverlayErrorBoundary>;
}
