import { useLayoutEffect, useState, type ReactNode } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { ChevronDown, ChevronLeft, MessageCircle, Settings } from "lucide-react";
import { AgentAvatar } from "@/components/AgentAvatar";
import { CompanyPatternIcon } from "@/components/CompanyPatternIcon";
import { useSettingsBack } from "@/components/settings-short/SettingsShell";
import { SidebarCompanyMenu } from "@/components/SidebarCompanyMenu";
import { SidebarNavItem } from "@/components/SidebarNavItem";
import { FlyoutAppearanceProvider } from "@/components/ui/flyout";
import { useBreadcrumbs } from "@/context/BreadcrumbContext";
import { useCompany } from "@/context/CompanyContext";
import { useSidebar } from "@/context/SidebarContext";
import { useShortMenus } from "@/hooks/useShortMenus";
import { useHoldUnverifiedSavedPaint } from "@/hooks/useUnverifiedSession";
import { Link, useLocation } from "@/lib/router";
import { SETTINGS_HOME_PATH } from "@/lib/settings-short";
import { firstUsable, useBigLetters, useOver, useOwnPress } from "./over";
import { usePlaces } from "./places";
import { useTalk } from "./talk";
import "./phone.css";

/** Where the button on top leads back to, on a page under another one. */
function useBack() {
  const settings = useSettingsBack();
  const { breadcrumbs } = useBreadcrumbs();
  return settings ?? breadcrumbs.slice(0, -1).reverse().find((crumb) => crumb.href) ?? null;
}

/**
 * The top of the phone. One button says where one is: the organization, the page above this one, or whom one talks to.
 * `tools` are the page's own buttons and stand at the right.
 */
export function PhoneTop({ tools }: { tools: ReactNode }) {
  const { mobileToolbar, breadcrumbs } = useBreadcrumbs();
  const { sidebarOpen, setSidebarOpen } = useSidebar();
  const { selectedCompany } = useCompany();
  const { elsewhere } = usePlaces();
  const held = useHoldUnverifiedSavedPaint(useQueryClient(), "float-phone-top");
  const talk = useTalk();
  const back = useBack();
  const { big, probe } = useBigLetters();
  const ownPress = useOwnPress();
  useOver(sidebarOpen, {
    parts: () => [...document.querySelectorAll('[data-mobile-drawer], [data-slot="mobile-drawer-backdrop"]')],
    into: () => firstUsable(document.querySelector("[data-mobile-drawer]")),
    opener: () => document.querySelector<HTMLElement>(".fl-where"),
  });

  const organization = held ? "" : selectedCompany?.name ?? "";
  const name = talk?.kind === "chat" ? talk.agent?.name ?? (held ? "" : breadcrumbs.at(-1)?.label ?? "") : organization;
  const face = talk?.kind === "chat"
    ? talk.agent ? <AgentAvatar agent={talk.agent} size={24} /> : null
    : selectedCompany && !held ? <CompanyPatternIcon companyName={selectedCompany.name} logoUrl={selectedCompany.logoUrl} className="fl-where-mark" /> : null;
  return (
    <div className="fl-top" data-letters={big ? "big" : undefined}>
      {probe}
      <div className="fl-top-row" {...ownPress}>
        {!talk && back ? (
          <Link to={back.href!} onClick={back.onClick} className="fl-press fl-where fl-glass" data-back><ChevronLeft size={22} className="shrink-0" aria-hidden /><b className="fl-where-name">{back.label}</b></Link>
        ) : (
          <button
            type="button" className="fl-press fl-where fl-glass" data-small={talk?.kind === "task" || undefined} aria-expanded={sidebarOpen}
            aria-label={[name, "Smarties and recent tasks", elsewhere ? `${elsewhere} unread chats` : ""].filter(Boolean).join(", ")}
            onClick={() => setSidebarOpen(!sidebarOpen)}
          >
            {face}{talk?.kind === "task" ? null : <><b className="fl-where-name">{name}</b><ChevronDown size={16} className="shrink-0" aria-hidden /></>}
            {elsewhere ? <em className="fl-badge" aria-hidden>{elsewhere > 99 ? "99+" : elsewhere}</em> : null}
          </button>
        )}
        <div className="fl-top-tools" data-wide={mobileToolbar ? "" : undefined}>{mobileToolbar ?? tools}</div>
      </div>
    </div>
  );
}

/**
 * The page's name under that button, for pages that do not bring a title of their own yet. It also leaves the room the
 * button takes. A Float page (`.fl-page`) brings both.
 */
export function PhoneTitle({ children }: { children?: ReactNode }) {
  const { pathname } = useLocation();
  const { breadcrumbs } = useBreadcrumbs();
  const talk = useTalk();
  const crumb = breadcrumbs.at(-1);
  const label = crumb?.label ?? "";
  const [has, setHas] = useState<"page" | "title" | null>(null);
  const talking = Boolean(talk);
  useLayoutEffect(() => {
    const main = document.getElementById("main-content");
    if (!main || talking) return;
    const look = () => setHas(
      main.querySelector(".fl-page") ? "page"
        : [...main.querySelectorAll<HTMLElement>("h1, h2")].some((heading) => heading.offsetWidth > 1 && heading.textContent?.trim() === label) ? "title" : null,
    );
    look();
    let frame = 0;
    const observer = new MutationObserver(() => { frame ||= requestAnimationFrame(() => { frame = 0; look(); }); });
    observer.observe(main, { childList: true, subtree: true });
    return () => { observer.disconnect(); cancelAnimationFrame(frame); };
  }, [pathname, label, talking]);
  if (talking || has === "page") return null;
  return (
    <>
      <div className="fl-top-room">
        {crumb && has !== "title" ? (
          <div className="fl-top-title"><h1>{crumb.control ?? <>{crumb.leading}{label}</>}</h1>{crumb.control ? null : crumb.trailing}</div>
        ) : null}
      </div>
      {children}
    </>
  );
}

/** The head of the window behind that button: the organizations, and Settings. */
export function PhoneHead() {
  const { setSidebarOpen } = useSidebar();
  const { short } = useShortMenus();
  return (
    <div className="fl-head fl-head-phone">
      <div className="fl-org"><FlyoutAppearanceProvider><SidebarCompanyMenu /></FlyoutAppearanceProvider></div>
      <Link to={short ? SETTINGS_HOME_PATH : "/company/settings"} className="fl-icon" aria-label="Settings" onClick={() => setSidebarOpen(false)}><Settings size={19} aria-hidden /></Link>
    </div>
  );
}

/** Under the Smarties: every chat there is, also with agents that are nobody's Smarty. */
export const PhoneChats = () => <div className="design-sidebar-primary"><SidebarNavItem className="design-sidebar-item" to="/chats" end label="All chats" icon={MessageCircle} /></div>;
