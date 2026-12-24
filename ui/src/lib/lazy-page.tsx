import { createElement, useEffect, useState, type ComponentType } from "react";
import { PaperclipLoading } from "../components/AnimatedPaperclipIcon";

/**
 * Fork: React's `lazy` for a whole page, without Suspense. After its loading mark, Suspense keeps the page before it
 * mounted but hidden, and draws the loaded page at React's lowest priority. The live updates of a hidden chat came
 * first each time, so the first visit to a page could show "Loading…" for many seconds on a slow computer.
 */
export function lazyPage<P extends object>(load: () => Promise<{ default: ComponentType<P> }>): ComponentType<P> {
  let page: ComponentType<P> | undefined;
  let loading: Promise<void> | undefined;
  const start = () => {
    if (!loading) {
      loading = load().then((module) => { page = module.default; });
      loading.catch(() => undefined);
    }
    return loading;
  };
  return function LazyPage(props: P) {
    const [failure, setFailure] = useState<{ error: unknown }>();
    const [, setLoaded] = useState(Boolean(page));
    if (!page) void start();
    useEffect(() => {
      let shown = true;
      start().then(() => { if (shown) setLoaded(true); }, (error: unknown) => { if (shown) setFailure({ error }); });
      return () => { shown = false; };
    }, []);
    // The route's error boundary shows a failed load, as it does for `lazy`.
    if (failure) throw failure.error;
    return page ? createElement(page, props) : <PaperclipLoading className="min-h-full" />;
  };
}
