/**
 * The short Settings beside (computer) and above (phone) a settings page. Today's side list
 * and tab bar draw these in their own place when `navigation.advanced` is hidden.
 */
import { ArrowLeft, ChevronLeft, ServerCog } from "lucide-react";
import { Link, useLocation, useParams } from "@/lib/router";
import { classifyShellRoute } from "@/lib/shell-navigation";
import { SERVER_PATH, SETTINGS_HOME_PATH, settingsRowFor } from "@/lib/settings-short";
import { ContextualSidebarFrame } from "../ContextualSidebarFrame";
import { primarySidebarStyles } from "../primary-sidebar-styles";
import { SidebarNavItem } from "../SidebarNavItem";
import { useServerDoor, useSettingsRows } from "./useSettingsRows";

function useSettingsPlace() {
  const { pathname, search } = useLocation();
  const { companyPrefix } = useParams<{ companyPrefix?: string }>();
  const segments = classifyShellRoute(pathname, companyPrefix).companySegments;
  return { segments, current: settingsRowFor(segments, search) };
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
          <SidebarNavItem to="/chats" label="Back to app" icon={ArrowLeft} />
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
              active={current === row.key}
            />
          ))}
        </div>
        {door.show ? (
          <div className="flex flex-col gap-0.5 border-t border-border pt-3">
            <SidebarNavItem to={SERVER_PATH} label="Server" icon={ServerCog} active={current === "server"} />
            <p className="pl-10.5 pr-4 text-xs text-muted-foreground">Administrators only</p>
          </div>
        ) : null}
      </nav>
    </ContextualSidebarFrame>
  );
}

/** On the phone Settings is a list, and each page leads back to the list it came from. */
export function ShortSettingsBack() {
  const { segments, current } = useSettingsPlace();
  const door = useServerDoor();
  const onHome = segments[2]?.toLowerCase() === "home";
  if (onHome) return null;
  const onServerList = segments[2]?.toLowerCase() === "server" && !segments[3];
  const behindDoor = door.show && current === "server" && !onServerList;
  return (
    <nav aria-label="Settings" className="-ml-2">
      <Link
        to={behindDoor ? SERVER_PATH : SETTINGS_HOME_PATH}
        className="inline-flex min-h-11 items-center gap-1 rounded-md px-2 text-sm font-medium text-muted-foreground"
      >
        <ChevronLeft className="size-4" aria-hidden />
        {behindDoor ? "Server" : "Settings"}
      </Link>
    </nav>
  );
}
