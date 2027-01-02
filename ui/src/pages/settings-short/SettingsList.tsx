import { ChevronRight, type LucideIcon } from "lucide-react";
import { Badge } from "@/components/ui/badge";
import { Link } from "@/lib/router";

export interface SettingsListItem {
  key: string;
  label: string;
  hint?: string;
  to: string;
  icon: LucideIcon;
  badge?: number;
}

/** Rows that each open with one press. */
export function SettingsList({ label, items }: { label: string; items: SettingsListItem[] }) {
  return (
    <ul aria-label={label} className="divide-y divide-border overflow-hidden rounded-xl border border-border">
      {items.map(({ key, label: name, hint, to, icon: Icon, badge }) => (
        <li key={key}>
          <Link
            to={to}
            className="flex min-h-13 items-center gap-3 px-4 py-2 text-sm text-foreground no-underline transition-colors hover:bg-accent/50"
          >
            <Icon className="size-4 shrink-0 text-muted-foreground" aria-hidden />
            <span className="min-w-0 flex-1">
              <span className="block truncate font-medium">{name}</span>
              {hint ? <span className="block text-xs text-muted-foreground">{hint}</span> : null}
            </span>
            {badge ? <Badge variant="secondary">{badge}</Badge> : null}
            <ChevronRight className="size-4 shrink-0 text-muted-foreground" aria-hidden />
          </Link>
        </li>
      ))}
    </ul>
  );
}
