import { createContext, useCallback, useContext, useEffect, useMemo, useState, useSyncExternalStore, type ReactNode, type MouseEventHandler } from "react";
import { QueryClientContext, type QueryClient } from "@tanstack/react-query";
import { useHoldUnverifiedSavedPaint, useUnverifiedSession } from "../hooks/useUnverifiedSession";
import { queryKeys } from "../lib/queryKeys";
import { shortSettingsCrumbs } from "../lib/settings-short";

export interface Breadcrumb {
  label: string;
  documentTitle?: string;
  href?: string;
  /** Optional handler for preserving local work before navigating. */
  onClick?: MouseEventHandler<HTMLAnchorElement>;
  /**
   * Optional task identifier (e.g. "PAP-1204") rendered in gray monospace
   * between the leading glyph and the label.
   */
  identifier?: string;
  /** Optional node rendered before the label (e.g. a status glyph). */
  leading?: ReactNode;
  /**
   * Stable identity for `leading` so equality/diffing works without comparing
   * React nodes by reference (which always differ across renders). Set this to
   * a primitive that changes only when the rendered `leading` should change.
   */
  leadingKey?: string;
  /** Optional action beside the label, outside the breadcrumb link. */
  trailing?: ReactNode;
  /** Stable identity for the action, following leadingKey semantics. */
  trailingKey?: string;
  /** Optional control that replaces the visible label and its leading/trailing nodes. */
  control?: ReactNode;
  /** Stable identity for the control, following leadingKey semantics. */
  controlKey?: string;
}

interface BreadcrumbContextValue {
  breadcrumbs: Breadcrumb[];
  setBreadcrumbs: (crumbs: Breadcrumb[]) => void;
  breadcrumbToolbar: ReactNode | null;
  setBreadcrumbToolbar: (node: ReactNode | null) => void;
  breadcrumbPanelControl: BreadcrumbPanelControl | null;
  setBreadcrumbPanelControl: (control: BreadcrumbPanelControl | null) => void;
  mobileToolbar: ReactNode | null;
  setMobileToolbar: (node: ReactNode | null) => void;
}

export interface BreadcrumbPanelControl {
  open: boolean;
  onToggle: () => void;
}

interface BreadcrumbProviderProps {
  children: ReactNode;
  companyName?: string | null;
  /** The address of the page the crumbs describe. */
  viewPath?: string | null;
}

const BreadcrumbContext = createContext<BreadcrumbContextValue | null>(null);
const EMPTY_BREADCRUMBS: Breadcrumb[] = [];

/** The person the cached auth session names, or null when it names nobody. */
function useCachedSessionUserId(client: QueryClient | null | undefined): string | null {
  const subscribe = useCallback((listener: () => void) => {
    if (!client) return () => {};
    return client.getQueryCache().subscribe(listener);
  }, [client]);
  return useSyncExternalStore(
    subscribe,
    () => {
      const state = client?.getQueryState<{ user?: { id?: string }; session?: { userId?: string } } | null>(queryKeys.auth.session);
      return state?.data?.user?.id ?? state?.data?.session?.userId ?? null;
    },
    () => null,
  );
}

export const DOCUMENT_TITLE_SEPARATOR = " • ";

/** The short Settings calls some pages by other names. This provider also runs without a query client. */
function useSettingsNames(client: QueryClient | null | undefined, crumbs: Breadcrumb[]): Breadcrumb[] {
  const subscribe = useCallback((listener: () => void) => {
    if (!client) return () => {};
    return client.getQueryCache().subscribe(listener);
  }, [client]);
  const short = useSyncExternalStore(
    subscribe,
    () => client?.getQueryData<{ hiddenSettings?: string[] }>(queryKeys.health)?.hiddenSettings?.includes("navigation.advanced") === true,
    () => false,
  );
  return useMemo(() => (short ? shortSettingsCrumbs(crumbs) : crumbs), [short, crumbs]);
}

function breadcrumbsEqual(left: Breadcrumb[], right: Breadcrumb[]) {
  if (left === right) return true;
  if (left.length !== right.length) return false;
  for (let index = 0; index < left.length; index += 1) {
    if (
      left[index]?.label !== right[index]?.label
      || left[index]?.documentTitle !== right[index]?.documentTitle
      || left[index]?.onClick !== right[index]?.onClick
      || left[index]?.href !== right[index]?.href
      || left[index]?.identifier !== right[index]?.identifier
      || left[index]?.leadingKey !== right[index]?.leadingKey
      || left[index]?.trailingKey !== right[index]?.trailingKey
      || left[index]?.controlKey !== right[index]?.controlKey
    ) {
      return false;
    }
  }
  return true;
}

export function buildDocumentTitle(breadcrumbs: Breadcrumb[], companyName?: string | null) {
  const pageParts = breadcrumbs.length === 0
    ? []
    : [...breadcrumbs].reverse().map((breadcrumb) => {
      const title = breadcrumb.documentTitle?.trim() || breadcrumb.label;
      const identifier = breadcrumb.identifier?.trim();
      return identifier && identifier !== title.trim()
        ? `${identifier} — ${title}`
        : title;
    });
  const companyPart = companyName?.trim() ? [companyName.trim()] : [];
  const parts = [...pageParts, ...companyPart, "Paperclip"];
  return parts.join(DOCUMENT_TITLE_SEPARATOR);
}

export function BreadcrumbProvider({ children, companyName, viewPath }: BreadcrumbProviderProps) {
  const client = useContext(QueryClientContext);
  const sessionUnverified = useUnverifiedSession(client);
  const sessionUserId = useCachedSessionUserId(client);
  const [restoredFor, setRestoredFor] = useState<string | null>(null);
  const [breadcrumbs, setBreadcrumbsState] = useState<Breadcrumb[]>([]);
  const [breadcrumbToolbar, setBreadcrumbToolbarState] = useState<ReactNode | null>(null);
  const [breadcrumbPanelControl, setBreadcrumbPanelControlState] =
    useState<BreadcrumbPanelControl | null>(null);
  const [mobileToolbar, setMobileToolbarState] = useState<ReactNode | null>(null);

  const setBreadcrumbs = useCallback((crumbs: Breadcrumb[]) => {
    setBreadcrumbsState((current) => (breadcrumbsEqual(current, crumbs) ? current : crumbs));
  }, []);

  const setMobileToolbar = useCallback((node: ReactNode | null) => {
    setMobileToolbarState(node);
  }, []);

  const setBreadcrumbToolbar = useCallback((node: ReactNode | null) => {
    setBreadcrumbToolbarState(node);
  }, []);

  const setBreadcrumbPanelControl = useCallback((control: BreadcrumbPanelControl | null) => {
    setBreadcrumbPanelControlState(control);
  }, []);

  useEffect(() => {
    if (sessionUnverified && sessionUserId) setRestoredFor(sessionUserId);
  }, [sessionUnverified, sessionUserId]);
  // Fork: crumbs and the organization name of a restored session stay hidden while its identity answer is
  // pending and the server is reachable; in a declared outage they show as before. When the answer names
  // nobody, or another person, the restored person's crumbs are dropped, so neither the sign-in page nor
  // the next account's page title inherits them.
  const leftRestoredAccount = restoredFor !== null && sessionUserId !== restoredFor;
  // The crumbs shown in an outage stay shown on recovery, for as long as the page at this address stays open.
  const holdSavedPaint = useHoldUnverifiedSavedPaint(client, viewPath);
  const hideSavedChrome = holdSavedPaint || leftRestoredAccount;
  const shownBreadcrumbs = useSettingsNames(client, breadcrumbs);
  const visibleBreadcrumbs = hideSavedChrome ? EMPTY_BREADCRUMBS : shownBreadcrumbs;
  const visibleCompanyName = hideSavedChrome ? null : companyName;

  useEffect(() => {
    document.title = buildDocumentTitle(visibleBreadcrumbs, visibleCompanyName);
  }, [visibleBreadcrumbs, visibleCompanyName]);

  useEffect(() => {
    if (!leftRestoredAccount) return;
    setBreadcrumbsState([]);
    if (sessionUserId) setRestoredFor(null);
  }, [leftRestoredAccount, sessionUserId]);

  // An address change re-renders this provider; the readers of the crumbs change only with the value.
  const value = useMemo(() => ({
    breadcrumbs: visibleBreadcrumbs,
    setBreadcrumbs,
    breadcrumbToolbar,
    setBreadcrumbToolbar,
    breadcrumbPanelControl,
    setBreadcrumbPanelControl,
    mobileToolbar,
    setMobileToolbar,
  }), [visibleBreadcrumbs, setBreadcrumbs, breadcrumbToolbar, setBreadcrumbToolbar, breadcrumbPanelControl, setBreadcrumbPanelControl, mobileToolbar, setMobileToolbar]);

  return (
    <BreadcrumbContext.Provider
      value={value}
    >
      {children}
    </BreadcrumbContext.Provider>
  );
}

export function useOptionalBreadcrumbs() {
  return useContext(BreadcrumbContext);
}

export function useBreadcrumbs() {
  const ctx = useContext(BreadcrumbContext);
  if (!ctx) {
    throw new Error("useBreadcrumbs must be used within BreadcrumbProvider");
  }
  return ctx;
}
