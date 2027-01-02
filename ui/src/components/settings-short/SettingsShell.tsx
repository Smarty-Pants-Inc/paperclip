/**
 * The short Settings beside (computer) and above (phone) a settings page. Today's side list
 * and tab bar draw these in their own place when `navigation.advanced` is hidden.
 */
import { ArrowLeft, ChevronLeft, ServerCog } from "lucide-react";
import { Link, useLocation, useParams } from "@/lib/router";
import { classifyShellRoute } from "@/lib/shell-navigation";
import { isShortSettingsAreaPath, SERVER_PATH, SETTINGS_HOME_PATH, settingsRowFor } from "@/lib/settings-short";
import { useShortMenus } from "@/hooks/useShortMenus";
import { isFloat } from "@/float/float";
import { ContextualSidebarFrame } from "../ContextualSidebarFrame";
import { primarySidebarStyles } from "../primary-sidebar-styles";
import { SidebarNavItem } from "../SidebarNavItem";
import { useServerDoor, useSettingsRows } from "./useSettingsRows";

function useSettingsPlace() {
  const { pathname, search } = useLocation();
  const { companyPrefix } = useParams<{ companyPrefix?: string }>();
  const { companySegments: segments, builtInContextualSurface } = classifyShellRoute(pathname, companyPrefix);
  const inSettings = builtInContextualSurface === "settings" || isShortSettingsAreaPath(segments);
  return { segments, inSettings, current: settingsRowFor(segments, search) };
}

export function ShortSettingsSidebar() {
  const rows = useSettingsRows();
  const door = useServerDoor();
  const { current } = useSettingsPlace();
  return (
    <ContextualSidebarFrame
      surface="settings"
      title="Settings"
      showHeader={false}
      className={primarySidebarStyles.surface}
    >
      <div data-slot="settings-sidebar-header" className="flex h-(--sz-60px) shrink-0 items-center px-3">
        <div data-slot="settings-back-group" className={`${primarySidebarStyles.group} w-full`}>
          <SidebarNavItem to="/" label="Back to app" icon={ArrowLeft} />
        </div>
      </div>
      <nav aria-label="Settings" data-slot="contextual-sidebar-nav" className={primarySidebarStyles.nav}>
        <div data-slot="contextual-sidebar-group" className={primarySidebarStyles.group}>
          {rows.map((row) => (
            <SidebarNavItem
              key={row.key}
              to={row.to}
              label={row.label}
              icon={row.icon}
              badge={row.badge}
              currentPage={current === row.key}
            />
          ))}
        </div>
        {door.show ? (
          <div className="flex flex-col gap-0.5 border-t border-border pt-3">
            <SidebarNavItem to={SERVER_PATH} label="Server" icon={ServerCog} currentPage={current === "server"} />
            <p className="pl-10.5 pr-4 text-xs text-muted-foreground">Administrators only</p>
          </div>
        ) : null}
      </nav>
    </ContextualSidebarFrame>
  );
}

/** On the phone Settings is a list, and each page leads back to the list it came from. */
function useBackToList(): { label: string; href: string; onClick?: undefined } | null {
  const { segments, current } = useSettingsPlace();
  const door = useServerDoor();
  const path = `/${segments.join("/")}`.toLowerCase();
  if (path === SETTINGS_HOME_PATH) return null;
  return door.show && current === "server" && path !== SERVER_PATH ? { label: "Server", href: SERVER_PATH } : { label: "Settings", href: SETTINGS_HOME_PATH };
}

/** The same for Float's button on top, which stands on every page. */
export function useSettingsBack() {
  const { short } = useShortMenus();
  const { inSettings } = useSettingsPlace();
  const back = useBackToList();
  return short && inSettings ? back : null;
}

export function ShortSettingsBack() {
  const back = useBackToList();
  const onTop = useSettingsBack();
  if (!back || (isFloat() && onTop)) return null;
  return (
    <nav aria-label="Settings" className="-ml-2">
      <Link
        to={back.href}
        className="inline-flex min-h-11 items-center gap-1 rounded-md px-2 text-sm font-medium text-muted-foreground"
      >
        <ChevronLeft className="size-4" aria-hidden />
        {back.label}
      </Link>
    </nav>
  );
}
