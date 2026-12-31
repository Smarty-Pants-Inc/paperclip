import { useEffect } from "react";
import { ServerCog } from "lucide-react";
import { useServerDoor, useServerRows } from "@/components/settings-short/useSettingsRows";
import { useBreadcrumbs } from "@/context/BreadcrumbContext";
import { SETTINGS_HOME_PATH } from "@/lib/settings-short";
import { SettingsList } from "./SettingsList";

/** The one door for what only whoever runs the server needs. */
export function ServerPage() {
  const door = useServerDoor();
  const rows = useServerRows();
  const { setBreadcrumbs } = useBreadcrumbs();

  useEffect(() => {
    setBreadcrumbs([{ label: "Settings", href: SETTINGS_HOME_PATH }, { label: "Server" }]);
  }, [setBreadcrumbs]);

  if (!door.known) return <div className="text-sm text-muted-foreground">Loading...</div>;

  return (
    <div className="max-w-2xl space-y-4">
      <div className="space-y-1">
        <div className="flex items-center gap-2">
          <ServerCog className="h-5 w-5 text-muted-foreground" />
          <h1 className="text-lg font-semibold">Server</h1>
        </div>
        <p className="text-sm text-muted-foreground">Administrators only.</p>
      </div>
      {/* The door is not a lock: who reaches this address anyway gets the same list an owner gets,
          and every page behind it answers him as it did before. */}
      <SettingsList label="Server" items={rows} />
    </div>
  );
}
