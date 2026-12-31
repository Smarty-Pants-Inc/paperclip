import { Moon, Sun } from "lucide-react";
import { Button } from "@/components/ui/button";
import { useTheme } from "@/context/ThemeContext";

/** The person's own light or dark, kept in this browser like the account menu's switch. */
export function ThemeChoice() {
  const { theme, setTheme } = useTheme();
  return (
    <section className="space-y-2">
      <h2 className="text-sm font-semibold">Appearance</h2>
      <p className="text-sm text-muted-foreground">How the app looks for you on this device.</p>
      <div className="flex flex-wrap gap-2" role="group" aria-label="Appearance">
        {([["light", "Light", Sun], ["dark", "Dark", Moon]] as const).map(([value, label, Icon]) => (
          <Button
            key={value}
            type="button"
            variant={theme === value ? "secondary" : "outline"}
            aria-pressed={theme === value}
            onClick={() => setTheme(value)}
          >
            <Icon className="size-4" aria-hidden />
            {label}
          </Button>
        ))}
      </div>
    </section>
  );
}
