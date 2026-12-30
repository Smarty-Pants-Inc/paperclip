import type { ToolProfileConfiguration } from "@paperclipai/shared";
import { InlineBanner } from "@/components/InlineBanner";

/** The app's own access rules. Only rules in force count: archived ones are still stored, but nobody has access by them. */
export function appAccessRules(profiles: readonly ToolProfileConfiguration[] | undefined, connectionId: string) {
  const saved = profiles?.find((profile) => profile.profileKey === `app:${connectionId}`);
  return {
    inForce: saved?.status === "active" ? saved : undefined,
    missing: !profiles || saved?.status === "active" ? null : saved ? "archived" as const : "deleted" as const,
  };
}

/** Says why everything below is Off, and that a save is what turns access on again. */
export function AccessTakenAwayNote({ missing, canConfigure }: {
  missing: ReturnType<typeof appAccessRules>["missing"];
  canConfigure: boolean;
}) {
  // Someone who may not see the rules gets none from the server, so only a person who manages the app is told they are gone.
  if (!missing || (missing === "deleted" && !canConfigure)) return null;
  return (
    <InlineBanner tone="warning" title={missing === "archived" ? "Access was taken away here" : "This app has no access rules"}>
      {missing === "archived"
        ? "This app’s access rules are archived, so they give nobody access. Refreshing or signing in again doesn’t change that."
        : "They were deleted or never saved, so they give nobody access."}
      {canConfigure ? " Saving a change here gives access back, with what you choose." : null}
    </InlineBanner>
  );
}
