import { useQuery } from "@tanstack/react-query";
import {
  Boxes,
  Building2,
  Cpu,
  Download,
  FlaskConical,
  History,
  KeyRound,
  MonitorCog,
  Puzzle,
  Shield,
  ShieldAlert,
  SlidersHorizontal,
  Unplug,
  Upload,
  UserRoundPen,
  Users,
  Vault,
  type LucideIcon,
} from "lucide-react";
import { accessApi } from "@/api/access";
import { useCompany } from "@/context/CompanyContext";
import { useRowsThatAnswer } from "@/float/settings-rows";
import { useCloudInstance } from "@/hooks/useCloudInstance";
import { useHiddenSettings } from "@/hooks/useHiddenSettings";
import { INSTANCE_SETTINGS_PATH_PREFIX } from "@/lib/instance-settings";
import { queryKeys } from "@/lib/queryKeys";
import { PROFILE_PATH, SERVER_GENERAL_PATH, type SettingsRowKey } from "@/lib/settings-short";
import { usePluginSlots } from "@/plugins/slots";
import { companySettingsJoinsBadgeQueryOptions } from "../company-settings-sidebar-queries";

export interface SettingsRow {
  key: SettingsRowKey;
  label: string;
  to: string;
  icon: LucideIcon;
  badge?: number;
}

export interface ServerRow {
  key: string;
  label: string;
  hint: string;
  to: string;
  icon: LucideIcon;
}

/** The six rows, with the pages that plug-ins add below Connections. */
export function useSettingsRows(): SettingsRow[] {
  const { selectedCompanyId } = useCompany();
  const { hidden } = useHiddenSettings();
  const { slots } = usePluginSlots({
    slotTypes: ["companySettingsPage"],
    companyId: selectedCompanyId,
    enabled: !!selectedCompanyId,
  });
  const { data: badges } = useQuery(companySettingsJoinsBadgeQueryOptions(selectedCompanyId));
  const rows: (SettingsRow | false)[] = [
    !hidden.has("instance.profile") && { key: "you", label: "You", to: PROFILE_PATH, icon: UserRoundPen },
    { key: "org", label: "Org", to: "/company/settings", icon: Building2 },
    !hidden.has("company.members") && {
      key: "people",
      label: "People",
      to: "/company/settings/members",
      icon: Users,
      badge: badges?.joinRequests ?? 0,
    },
    !hidden.has("company.secrets") && { key: "keys", label: "Keys", to: "/company/settings/secrets", icon: KeyRound },
    { key: "connections", label: "Connections", to: "/apps", icon: Unplug },
    ...slots
      .filter((slot) => slot.routePath)
      .map((slot): SettingsRow => ({
        key: `plugin:${slot.routePath!.toLowerCase()}`,
        label: slot.displayName,
        to: `/company/settings/${slot.routePath}`,
        icon: Puzzle,
      })),
    { key: "activity", label: "Activity and costs", to: "/activity", icon: History },
  ];
  return useRowsThatAnswer(rows.filter((row): row is SettingsRow => row !== false));
}

/**
 * Who sees the "Server" door: whoever runs the server, and owners of this organization.
 * It only decides what is drawn. The server checks every request behind it as before.
 */
export function useServerDoor(): { show: boolean; serverAdmin: boolean; known: boolean } {
  const { selectedCompanyId } = useCompany();
  const { data, isSuccess, isError } = useQuery({
    queryKey: queryKeys.access.currentBoardAccess,
    queryFn: () => accessApi.getCurrentBoardAccess(),
    staleTime: 30_000,
  });
  const serverAdmin = data?.source === "local_implicit" || data?.isInstanceAdmin === true;
  const owner = data?.memberships?.some(
    (membership) =>
      membership.companyId === selectedCompanyId
      && membership.status === "active"
      && membership.membershipRole === "owner",
  ) === true;
  return { show: serverAdmin || owner, serverAdmin, known: isSuccess || isError };
}

/**
 * What is behind the door. An owner who does not run the server gets only the pages he
 * can use: the others answer him with "Instance admin access required".
 */
export function useServerRows(): ServerRow[] {
  const { hidden } = useHiddenSettings();
  const { serverAdmin } = useServerDoor();
  const isCloud = Boolean(useCloudInstance());
  const instance = (page: string) => `${INSTANCE_SETTINGS_PATH_PREFIX}/${page}`;
  const rows: (ServerRow | false)[] = [
    {
      key: "general",
      label: "General",
      hint: serverAdmin
        ? "New agents, budget owner, cards, AI billing, deployment and backups"
        : "New agents, budget owner, cards and AI billing",
      to: SERVER_GENERAL_PATH,
      icon: SlidersHorizontal,
    },
    { key: "skills", label: "Skills", hint: "Instructions that agents can use", to: "/skills", icon: Boxes },
    serverAdmin && !hidden.has("instance.environments") && {
      key: "environments",
      label: "Environments",
      hint: "Where agents run",
      to: instance("environments"),
      icon: MonitorCog,
    },
    serverAdmin && !hidden.has("instance.access") && {
      key: "access",
      label: "Access",
      hint: "Who runs this server",
      to: instance("access"),
      icon: Shield,
    },
    serverAdmin && !hidden.has("instance.experimental") && {
      key: "experimental",
      label: "Experimental",
      hint: "Features that are still being tried",
      to: instance("experimental"),
      icon: FlaskConical,
    },
    serverAdmin && !hidden.has("instance.plugins") && {
      key: "plugins",
      label: "System plugins",
      hint: "Add-ons of the server",
      to: instance("plugins"),
      icon: Puzzle,
    },
    serverAdmin && !hidden.has("instance.adapters") && {
      key: "adapters",
      label: "Adapters",
      hint: "The programs that run agents",
      to: instance("adapters"),
      icon: Cpu,
    },
    {
      key: "models",
      label: "Models and checks",
      hint: "Decision model, injection check and fast response",
      to: "/company/settings/connections",
      icon: ShieldAlert,
    },
    !hidden.has("company.secrets") && !hidden.has("company.secrets.vaults") && {
      key: "vaults",
      label: "Outside vaults",
      hint: "Keys kept in another service",
      to: "/company/settings/secrets?tab=vaults",
      icon: Vault,
    },
    !hidden.has("company.export") && {
      key: "export",
      label: "Export",
      hint: "Take this organization with you",
      to: "/company/export",
      icon: Download,
    },
    !isCloud && !hidden.has("company.import") && {
      key: "import",
      label: "Import",
      hint: "Bring a team in from files",
      to: "/company/import",
      icon: Upload,
    },
  ];
  return rows.filter((row): row is ServerRow => row !== false);
}
