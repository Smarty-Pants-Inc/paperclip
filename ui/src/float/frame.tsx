import { lazy, Suspense, useCallback, useEffect, useLayoutEffect, useRef, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { PanelLeft, Search } from "lucide-react";
import { CompanyPatternIcon } from "@/components/CompanyPatternIcon";
import { SidebarCompanyMenu } from "@/components/SidebarCompanyMenu";
import { FlyoutAppearanceProvider } from "@/components/ui/flyout";
import { useCompany } from "@/context/CompanyContext";
import { useSidebar } from "@/context/SidebarContext";
import { useHoldUnverifiedSavedPaint } from "@/hooks/useUnverifiedSession";
import { isMacPlatform } from "@/lib/keyboardShortcuts";
import "./frame.css";

const loadSearch = () => import("./FloatSearch");
const FloatSearch = lazy(loadSearch);
let openings = 0;

/** The Search button and the keys do the same: both arrive as this one key press, as everywhere else in the app. */
export const openSearch = () => document.dispatchEvent(new KeyboardEvent("keydown", { key: "k", metaKey: true, bubbles: true, cancelable: true }));
const warmSearch = { onPointerEnter: () => void loadSearch(), onFocus: () => void loadSearch() };

/** The top of the sidebar on a computer: the organization, and Search under it. It stays when a page brings its own list. */
export function FloatHead() {
  const { toggleSidebar } = useSidebar();
  return (
    <div className="fl-head">
      <div className="fl-org"><FlyoutAppearanceProvider><SidebarCompanyMenu /></FlyoutAppearanceProvider></div>
      <button type="button" className="fl-icon" aria-label="Hide the sidebar" title="Hide the sidebar" onClick={toggleSidebar}><PanelLeft size={17} aria-hidden /></button>
      <button type="button" className="fl-find" aria-label="Search" aria-haspopup="dialog" onClick={openSearch} {...warmSearch}>
        <Search size={17} aria-hidden /><span>Search</span><kbd>{isMacPlatform() ? "⌘K" : "Ctrl K"}</kbd>
      </button>
    </div>
  );
}

/** What floats at the top left while the sidebar is hidden. */
function ShowSidebar() {
  const { toggleSidebar } = useSidebar();
  const { selectedCompany } = useCompany();
  const held = useHoldUnverifiedSavedPaint(useQueryClient(), "float-show-sidebar");
  return (
    <div className="fl-show">
      <button type="button" aria-label="Show the sidebar" title="Show the sidebar" onClick={toggleSidebar}>
        {selectedCompany && !held ? <CompanyPatternIcon companyName={selectedCompany.name} logoUrl={selectedCompany.logoUrl} className="fl-show-mark" /> : null}
        <PanelLeft size={17} aria-hidden />
      </button>
      <button type="button" aria-label="Search" title="Search" aria-haspopup="dialog" onClick={openSearch} {...warmSearch}><Search size={17} aria-hidden /></button>
    </div>
  );
}

/** Search on a computer, and the way back to a hidden sidebar. Ctrl K and Cmd K open Search from anywhere. */
export function FloatDesk() {
  const { sidebarOpen, isMobile } = useSidebar();
  const [open, setOpen] = useState(0);
  // Which opening of Search is asked for, 0 is none; and what is typed before it stands there, null while nobody waits.
  const wanted = useRef(0);
  const early = useRef<string | null>(null);
  const close = useCallback(() => { wanted.current = 0; early.current = null; setOpen(0); }, []);
  const takeEarly = useCallback(() => { const typed = early.current ?? ""; early.current = null; return typed; }, []);
  // Hidden or shown, the sidebar takes the pressed button with it. The keyboard goes on to the one that undoes it.
  const was = useRef(sidebarOpen);
  useLayoutEffect(() => {
    if (was.current === sidebarOpen) return;
    was.current = sidebarOpen;
    const at = document.activeElement;
    const lost = sidebarOpen ? !at || at === document.body : at?.closest(".sidebar-shell");
    if (lost) document.querySelector<HTMLElement>(sidebarOpen ? ".fl-head .fl-icon" : ".fl-show button")?.focus({ preventScroll: true });
  }, [sidebarOpen]);
  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      if (event.key.toLowerCase() !== "k" || !(event.metaKey || event.ctrlKey) || event.shiftKey || event.altKey) return;
      event.preventDefault();
      if (wanted.current) return;
      const mine = wanted.current = (openings += 1);
      early.current = "";
      const file = loadSearch();
      const show = () => void file.then(() => { if (wanted.current === mine) setOpen(mine); }, () => { if (wanted.current === mine) close(); });
      // A plug-in's menu can stand in the browser's top layer, where it would lie over Search.
      document.querySelectorAll<HTMLElement>("[popover]:popover-open").forEach((menu) => menu.hidePopover());
      // One of the app's own menus would stay open behind it. Once closed, a menu gives the keyboard back to its button,
      // so Search opens after that and keeps it.
      const menu = document.activeElement?.closest("[role=menu]");
      if (!menu) return show();
      menu.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true, cancelable: true }));
      let frames = 60;
      const openAfter = () => void (menu.isConnected && frames-- > 0 ? requestAnimationFrame(openAfter) : setTimeout(show));
      openAfter();
    };
    // From the key press until Search stands there, what is typed or pasted is Search's: it must not operate the page behind.
    const onEarly = (event: KeyboardEvent) => {
      if (early.current === null || !event.isTrusted) return;
      event.stopImmediatePropagation();
      // The browser's own keys go on working, such as the one that pastes. The page's don't.
      if ((event.ctrlKey || event.metaKey) && !event.getModifierState("AltGraph")) { if (event.key.toLowerCase() === "k") event.preventDefault(); return; }
      event.preventDefault();
      if (event.key === "Escape") return close();
      if (event.key === "Backspace") early.current = early.current.slice(0, -1);
      else if (event.key.length === 1) early.current += event.key;
    };
    // The field of the page still has the keyboard: what would change it is stopped, and new words go to Search.
    const onEarlyInput = (event: ClipboardEvent | InputEvent) => {
      if (early.current === null || !event.isTrusted) return;
      event.preventDefault();
      event.stopImmediatePropagation();
      const words = event.type === "paste" ? (event as ClipboardEvent).clipboardData?.getData("text/plain")
        : event.type === "beforeinput" ? (event as InputEvent).data ?? (event as InputEvent).dataTransfer?.getData("text/plain") : null;
      if (words) early.current += words.replace(/[\r\n]+/g, " ");
    };
    // Whoever presses something else meanwhile has gone on without it.
    const onPress = () => { if (early.current !== null) close(); };
    document.addEventListener("keydown", onKey);
    window.addEventListener("keydown", onEarly, true);
    window.addEventListener("pointerdown", onPress, true);
    for (const change of ["paste", "cut", "beforeinput"] as const) window.addEventListener(change, onEarlyInput, true);
    return () => {
      document.removeEventListener("keydown", onKey);
      window.removeEventListener("keydown", onEarly, true);
      window.removeEventListener("pointerdown", onPress, true);
      for (const change of ["paste", "cut", "beforeinput"] as const) window.removeEventListener(change, onEarlyInput, true);
    };
  }, [close]);
  return (
    <>
      {sidebarOpen || isMobile ? null : <ShowSidebar />}
      {open ? <Suspense fallback={null}><FloatSearch key={open} onClose={close} takeEarly={takeEarly} /></Suspense> : null}
    </>
  );
}
