/** Only the reserved instance segment belongs to the host. Plug-ins may use home or server. */
import { useShortMenus } from "@/hooks/useShortMenus";
import { useParams } from "@/lib/router";
import { CompanySettings } from "../CompanySettings";
import { CompanySettingsPluginPage } from "../CompanySettingsPluginPage";
import { ServerPage } from "./ServerPage";
import { SettingsHome } from "./SettingsHome";

export function SettingsRoutes() {
  const { settingsRoutePath, "*": rest } = useParams<{ settingsRoutePath?: string; "*"?: string }>();
  const { short, loaded } = useShortMenus();
  if (!loaded) return null;
  if (short && settingsRoutePath === "instance") {
    switch (rest?.replace(/\/$/, "")) {
      case "home": return <SettingsHome />;
      case "server": return <ServerPage />;
      case "server/general": return <CompanySettings part="server" />;
    }
  }
  return <CompanySettingsPluginPage />;
}
