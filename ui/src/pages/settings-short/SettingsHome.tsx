import { useEffect } from "react";
import { ServerCog } from "lucide-react";
import { useServerDoor, useSettingsRows } from "@/components/settings-short/useSettingsRows";
import { useBreadcrumbs } from "@/context/BreadcrumbContext";
import { useSidebar } from "@/context/SidebarContext";
import { FloatPageTitle } from "@/float/page-titles";
import { Navigate } from "@/lib/router";
import { SERVER_PATH } from "@/lib/settings-short";
import { SettingsList } from "./SettingsList";

/**
 * Where "Settings" leads. A phone shows the list. A computer has the list beside the
 * page already, so it opens the first row: "You".
 */
export function SettingsHome() {
  const { isMobile } = useSidebar();
  const rows = useSettingsRows();
  const door = useServerDoor();
  const { setBreadcrumbs } = useBreadcrumbs();

  useEffect(() => {
    setBreadcrumbs([{ label: "Settings" }]);
  }, [setBreadcrumbs]);

  if (!isMobile) return <Navigate to={rows[0]!.to} replace />;

  return (
    <div className="space-y-4">
      <FloatPageTitle>Settings</FloatPageTitle>
      <SettingsList label="Settings" items={rows} />
      {door.show ? (
        <div className="border-t border-border pt-4" data-float-door="">
          <SettingsList
            label="Administrators only"
            items={[{ key: "server", label: "Server", hint: "Administrators only", to: SERVER_PATH, icon: ServerCog }]}
          />
        </div>
      ) : null}
    </div>
  );
}
