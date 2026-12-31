import type { ChangeEvent, ReactNode } from "react";
import { useRef } from "react";
import { CompanyPatternIcon } from "@/components/CompanyPatternIcon";
import type { CompanyEmergencyStopCardProps } from "@/components/CompanyEmergencyStopCard";
import { ToggleSwitch } from "@/components/ui/toggle-switch";
import { Link } from "@/lib/router";
import { SERVER_GENERAL_PATH } from "@/lib/settings-short";
import { FloatButton, Group, PageTitle } from "./parts";
import { OrgOwnerName } from "./settings-org-owner";
import { OrgTheme } from "./settings-org-theme";
import { StopAllWork } from "./stop-all-work";
import { FloatHint } from "./hint";
import "./settings-pages.css";

type Props = {
  name: string;
  onName: (value: string) => void;
  description: string;
  onDescription: (value: string) => void;
  renameWarning: boolean;
  logo: {
    companyName: string;
    url: string | null;
    onFile: (event: ChangeEvent<HTMLInputElement>) => void;
    onRemove: () => void;
    uploading: boolean;
    removing: boolean;
    errors: (string | null)[];
  };
  /** Null while nothing has changed. */
  save: { onSave: () => void; saving: boolean; ready: boolean; saved: boolean; error: string | null } | null;
  approval: { checked: boolean; onChange: (value: boolean) => void };
  crossOrg: { checked: boolean; allowed: boolean; pending: boolean; onChange: (value: boolean) => void; error: string | null };
  /** Today's picker and, if the members could not be read, today's error. */
  owner: ReactNode;
  /** Set where this person may not read the member list: the name stands in the picker's place. */
  ownerName: { companyId: string; userId: string | null } | null;
  stop: CompanyEmergencyStopCardProps | null;
  serverDoor: boolean;
  /** Who runs the server: today only they may change the theme. */
  serverAdmin: boolean;
};

/** "Org": today's fields and switches, one in each line. */
export function FloatOrg({ name, onName, description, onDescription, renameWarning, logo, save, approval, crossOrg, owner, ownerName, stop, serverDoor, serverAdmin }: Props) {
  const file = useRef<HTMLInputElement>(null);
  return (
    <div className="fl-set" data-float-set="org">
      <PageTitle title="Org" />
      <Group>
        <div className="fl-field">
          <span>
            <label htmlFor="fl-org-name">Name</label>
            <FloatHint text="The display name for your organization." />
          </span>
          <input id="fl-org-name" value={name} onChange={(event) => onName(event.target.value)} />
          {renameWarning ? (
            <span className="fl-set-note">
              Renaming can change this company's task ID prefix. Existing task IDs are renumbered and old task links stop resolving.
            </span>
          ) : null}
        </div>
        <div className="fl-field">
          <span>
            <label htmlFor="fl-org-description">What it does</label>
            <FloatHint text="Optional description shown in the organization profile." />
          </span>
          <input id="fl-org-description" value={description} placeholder="Optional organization description" onChange={(event) => onDescription(event.target.value)} />
        </div>
        <OrgTheme admin={serverAdmin} />
        <div className="fl-field">
          <span>
            Logo
            <FloatHint text="Upload a PNG, JPEG, WEBP, GIF, or SVG logo image." />
          </span>
          <div className="fl-set-buttons">
            <CompanyPatternIcon companyName={logo.companyName} logoUrl={logo.url} className="size-8 rounded-lg" />
            <input
              ref={file}
              type="file"
              accept="image/png,image/jpeg,image/webp,image/gif,image/svg+xml"
              onChange={logo.onFile}
              aria-label="Logo"
              hidden
            />
            <FloatButton onClick={() => file.current?.click()} disabled={logo.uploading}>
              {logo.uploading ? "Uploading logo..." : logo.url ? "Change logo" : "Upload logo"}
            </FloatButton>
            {logo.url ? (
              <FloatButton onClick={logo.onRemove} disabled={logo.removing}>
                {logo.removing ? "Removing..." : "Remove logo"}
              </FloatButton>
            ) : null}
          </div>
          {logo.errors.map((error) => (error ? <span key={error} role="alert" className="fl-set-note fl-set-problem">{error}</span> : null))}
        </div>
      </Group>
      {save ? (
        <div className="fl-set-under">
          <FloatButton kind="main" onClick={save.onSave} disabled={save.saving || !save.ready}>
            {save.saving ? "Saving..." : "Save changes"}
          </FloatButton>
          {save.saved ? <span role="status">Saved</span> : null}
          {save.error ? <span role="alert" className="fl-set-problem">{save.error}</span> : null}
        </div>
      ) : null}
      <Group>
        <div className="fl-field">
          <span className="fl-set-name">
            <span>Ask before anyone is hired</span>
            <FloatHint text="An authorized user must approve each hire before the agent can run." />
          </span>
          <ToggleSwitch
            data-testid="company-settings-team-approval-toggle"
            aria-label="Ask before anyone is hired"
            checked={approval.checked}
            onCheckedChange={approval.onChange}
          />
        </div>
        <div className="fl-field">
          <span className="fl-set-name">
            <span>Smarties may talk with other orgs</span>
            <FloatHint text="Lets each person's Smarty in this org message that person's Smarties in their other orgs. On by default." />
          </span>
          <ToggleSwitch
            data-testid="company-settings-smarties-cross-org-toggle"
            aria-label="Smarties may talk with other orgs"
            checked={crossOrg.checked}
            disabled={!crossOrg.allowed || crossOrg.pending}
            onCheckedChange={crossOrg.onChange}
          />
          {!crossOrg.allowed ? (
            <span className="fl-set-note" data-testid="company-settings-smarties-cross-org-owner-only">
              Only an owner of this org or an instance admin can change this.
            </span>
          ) : null}
          {crossOrg.error ? <span role="alert" className="fl-set-note fl-set-problem">{crossOrg.error}</span> : null}
        </div>
      </Group>
      <Group>
        <div className={ownerName ? undefined : "fl-set-owner"} data-testid="company-settings-decisions-section">
          {ownerName ? <OrgOwnerName {...ownerName} /> : owner}
        </div>
      </Group>
      {ownerName ? null : <p className="fl-foot">The decision owner saves as soon as you choose it.</p>}
      {stop ? <StopAllWork {...stop} /> : null}
      {serverDoor ? (
        <p className="fl-foot">
          Budget owner, cards and AI billing are under <Link to={SERVER_GENERAL_PATH} className="underline underline-offset-4">Server</Link>.
        </p>
      ) : null}
    </div>
  );
}
