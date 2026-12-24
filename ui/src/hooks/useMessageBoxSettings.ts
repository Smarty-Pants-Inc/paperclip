import { useWorkspacePreferenceQuery } from "./useWorkspacePreferenceQuery";

/** Fork: what this server's message boxes leave out. The settings travel with the person's own preference, so nothing more is read. */
export function useMessageBoxSettings() {
  const { userId, preference } = useWorkspacePreferenceQuery();
  const saved = userId && preference.data?.userId === userId ? preference.data : undefined;
  return { planModeHidden: saved?.planModeHidden === true, skillCommandsHidden: saved?.skillCommandsHidden === true };
}
