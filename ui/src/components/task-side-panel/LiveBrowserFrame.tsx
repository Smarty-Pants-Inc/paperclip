import { forwardRef, useImperativeHandle, useLayoutEffect, useMemo, useRef } from "react";
import {
  LIVE_BROWSER_FRAME_LOADED,
  LIVE_BROWSER_FRAME_OPEN,
  LIVE_BROWSER_FRAME_PATH,
  LIVE_BROWSER_FRAME_READY,
} from "@paperclipai/shared";
import { boardHasContentSecurityPolicy } from "@/lib/content-security-policy";

/**
 * The remote browser's live viewer. The board's Content-Security-Policy does
 * not name the viewer's origin, so the board loads the server's own page for
 * it, which may embed the viewer and nothing else. Without a board policy
 * (Storybook, tests) the viewer is embedded directly.
 */
export const LiveBrowserFrame = forwardRef<HTMLIFrameElement, { url: string; onLoaded: () => void }>(
  function LiveBrowserFrame({ url, onLoaded }, forwardedRef) {
    const iframeRef = useRef<HTMLIFrameElement>(null);
    useImperativeHandle(forwardedRef, () => iframeRef.current as HTMLIFrameElement);
    const useServerPage = useMemo(boardHasContentSecurityPolicy, []);
    const ready = useRef(false);
    const latest = useRef({ url, onLoaded });
    latest.current = { url, onLoaded };

    useLayoutEffect(() => {
      if (!useServerPage) return;
      const open = () =>
        iframeRef.current?.contentWindow?.postMessage(
          { type: LIVE_BROWSER_FRAME_OPEN, url: latest.current.url },
          window.location.origin,
        );
      const onMessage = (event: MessageEvent) => {
        if (event.source !== iframeRef.current?.contentWindow || event.origin !== window.location.origin) return;
        const type = (event.data as { type?: unknown } | null)?.type;
        if (type === LIVE_BROWSER_FRAME_READY) {
          ready.current = true;
          open();
        } else if (type === LIVE_BROWSER_FRAME_LOADED) {
          latest.current.onLoaded();
        }
      };
      window.addEventListener("message", onMessage);
      // A new address for a page that is already listening.
      if (ready.current) open();
      return () => window.removeEventListener("message", onMessage);
    }, [useServerPage, url]);

    return (
      <iframe
        ref={iframeRef}
        title="Live Browser Use browser"
        src={useServerPage ? LIVE_BROWSER_FRAME_PATH : url}
        onLoad={useServerPage ? undefined : onLoaded}
        referrerPolicy="no-referrer"
        allow="autoplay; clipboard-write"
        className="absolute inset-0 h-full w-full border-0"
      />
    );
  },
);
