/**
 * The addresses that exist only in the short Settings: the phone's list
 * (`settings/home`) and what is behind the "Server" door. With the switch off, and for
 * every other name, this is the plug-in settings page that answers these addresses today.
 */
import { useShortMenus } from "@/hooks/useShortMenus";
import { useParams } from "@/lib/router";
import { CompanySettings } from "../CompanySettings";
import { CompanySettingsPluginPage } from "../CompanySettingsPluginPage";
import { NotFoundPage } from "../NotFound";
import { ServerPage } from "./ServerPage";
import { SettingsHome } from "./SettingsHome";

export function SettingsRoutes() {
  const { settingsRoutePath, "*": rest } = useParams<{ settingsRoutePath?: string; "*"?: string }>();
  const { short, loaded } = useShortMenus();
  if (!loaded) return null;
  if (short && settingsRoutePath === "home" && !rest) return <SettingsHome />;
  if (short && settingsRoutePath === "server") {
    if (!rest) return <ServerPage />;
    return rest === "general" ? <CompanySettings part="server" /> : <NotFoundPage scope="board" />;
  }
  return <CompanySettingsPluginPage />;
}
