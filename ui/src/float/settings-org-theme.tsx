import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { describeError } from "@/api/errors";
import { instanceSettingsApi } from "@/api/instanceSettings";
import { NativeSelect } from "@/components/ui/select";
import { useHiddenSettings } from "@/hooks/useHiddenSettings";
import { queryKeys } from "@/lib/queryKeys";
import { applyUiThemeToDocument, offeredUiTheme, UI_THEMES } from "@/lib/ui-themes";
import { FloatHint } from "./hint";

/**
 * The line "Theme" on "Org". The theme is the server's, for everybody on it: who runs the server changes it here with
 * the same call as on the Server page, and the others see its name. Without a theme to offer there is no line.
 */
export function OrgTheme({ admin }: { admin: boolean }) {
  const { hidden, loaded } = useHiddenSettings();
  return UI_THEMES.length > 0 && loaded && !hidden.has("instance.general.uiTheme") ? <ThemeLine admin={admin} /> : null;
}

function ThemeLine({ admin }: { admin: boolean }) {
  const client = useQueryClient();
  const general = useQuery({ queryKey: queryKeys.instance.generalSettings, queryFn: () => instanceSettingsApi.getGeneral() });
  const save = useMutation({
    mutationFn: (uiTheme: string | null) => instanceSettingsApi.updateGeneral({ uiTheme }),
    onSuccess: async (saved) => {
      // The server's answer, not the choice, decides the look: an operator default can outlast a reset.
      applyUiThemeToDocument(offeredUiTheme(saved.uiTheme));
      await client.invalidateQueries({ queryKey: queryKeys.instance.generalSettings });
    },
  });
  if (!general.data) return null;
  const current = offeredUiTheme(general.data.uiTheme);
  return (
    <div className="fl-field">
      <span>
        {admin ? <label htmlFor="fl-org-theme">Theme</label> : "Theme"}
        <FloatHint text="The colours and fonts everyone sees on this instance. Default is the server's own choice. Other open pages change at their next load." />
      </span>
      {admin ? (
        <NativeSelect
          id="fl-org-theme"
          value={(save.isPending ? save.variables : current) ?? ""}
          aria-busy={save.isPending || undefined}
          onChange={(event) => save.mutate(event.target.value || null)}
        >
          <option value="">Default</option>
          {UI_THEMES.map((theme) => <option key={theme.id} value={theme.id}>{theme.label}</option>)}
        </NativeSelect>
      ) : (
        <span className="fl-set-value">{UI_THEMES.find((theme) => theme.id === current)?.label ?? "Default"}</span>
      )}
      {save.error ? <span role="alert" className="fl-set-note fl-set-problem">{describeError(save.error).body}</span> : null}
    </div>
  );
}
