import { useState, type ReactNode } from "react";
import type { OwnComputerTarget } from "@paperclipai/shared";
import { Button } from "@/components/ui/button";
import { Card } from "@/components/ui/card";

/** The program that will do the work, as the helper names it in its request. */
const PROGRAMS = {
  claude: { name: "Claude Code", account: "Claude" },
  codex: { name: "Codex", account: "ChatGPT" },
} as const;

export function ownComputerProgram(command: string) {
  return command.trim().toLowerCase().startsWith("codex") ? PROGRAMS.codex : PROGRAMS.claude;
}

function Section({ title, children }: { title: string; children: ReactNode }) {
  return (
    <section className="mt-5">
      <h2 className="text-sm font-medium">{title}</h2>
      <div className="mt-2 text-sm text-muted-foreground">{children}</div>
    </section>
  );
}

/**
 * What a person reads before their own computer may work for an organization.
 * It opens on the computer that is being connected. Each sentence is a promise,
 * so a change of behavior changes this page too.
 */
export function OwnComputerApproval({ computerName, targets, requestedCompanyId, command, canApprove, busy, error, onAllow, onRefuse }: {
  computerName: string; targets: OwnComputerTarget[]; requestedCompanyId: string | null; command: string;
  canApprove: boolean; busy: "allow" | "refuse" | null;
  error?: string; onAllow: (target: OwnComputerTarget) => void; onRefuse: () => void;
}) {
  const program = ownComputerProgram(command);
  const [chosenId, setChosenId] = useState<string | null>(null);
  const target = targets.find(row => row.companyId === (requestedCompanyId ?? chosenId));
  const organization = target?.companyName ?? "an organization";
  return (
    <div className="mx-auto max-w-xl py-10">
      <Card className="block p-6">
        <h1 className="text-xl font-semibold">Let {computerName} work for {organization}?</h1>
        <p className="mt-2 text-sm text-muted-foreground">
          Only allow this if you started the request on a computer you trust.
        </p>

        {!requestedCompanyId && targets.length > 0 && (
          <fieldset className="mt-5 space-y-2 text-sm" disabled={busy !== null}>
            <legend className="font-medium">Choose an organization</legend>
            {targets.map(row => (
              <label key={row.companyId} className="flex items-center gap-2">
                <input type="radio" name="organization" checked={chosenId === row.companyId}
                  onChange={() => setChosenId(row.companyId)} />
                {row.companyName}
              </label>
            ))}
          </fieldset>
        )}
        {target && (
          <Section title="What will change">
            {target.unavailable ? <p role="alert">{target.unavailable}</p> : <>
              <p>{target.agentId
                ? `${target.agentName} in ${organization} will move to ${computerName}.`
                : `You get a Smarty of your own in ${organization}.`}</p>
              {target.connected && <p>{target.connected.name} will be disconnected from {organization}.</p>}
            </>}
          </Section>
        )}

        <Section title="What it will do">
          <ul className="list-disc space-y-1 pl-5">
            <li>Only work you start goes to this computer. It can continue in the background after you close this page.</li>
            <li>Work uses your {program.name} sign-in and counts toward your {program.account} plan. Paid extra usage may apply if enabled on that account.</li>
            <li>{program.name} can access files and tools its permissions allow, including files outside the work folder.</li>
            <li>Chats, results and a record of the work are saved in the organization.</li>
          </ul>
        </Section>

        <Section title="How to stop it">
          <p>Choose Pause in the menu on your Smarty&apos;s page to stop new work. Work already running may continue for a while.</p>
          <p className="mt-2">To end this computer&apos;s access, revoke its key on your Smarty&apos;s API keys page.</p>
        </Section>

        {error && <p role="alert" className="mt-4 text-sm text-destructive">{error}</p>}
        {(!canApprove || !targets.length) && (
          <p className="mt-4 text-sm text-destructive">No organization is available for this request.</p>
        )}

        <div className="mt-5 flex items-center justify-between gap-3">
          <Button type="button" variant="outline" onClick={onRefuse} disabled={busy !== null}>Don&apos;t allow</Button>
          <Button onClick={() => target && onAllow(target)} disabled={!canApprove || !target || !!target.unavailable || busy !== null}>
            {busy === "allow" ? "Allowing..." : "Allow"}
          </Button>
        </div>
      </Card>
    </div>
  );
}

/** After the answer. The program on the computer goes on by itself. */
export function OwnComputerAnswered({ computerName, allowed }: { computerName: string; allowed: boolean }) {
  return (
    <div className="mx-auto max-w-xl py-10">
      <Card className="block p-6">
        <h1 className="text-xl font-semibold">{allowed ? `${computerName} is allowed` : `${computerName} is not allowed`}</h1>
        <p className="mt-2 text-sm text-muted-foreground">
          {allowed ? "It connects by itself now. You can close this page." : "Nothing was connected. To try again, paste the line once more."}
        </p>
      </Card>
    </div>
  );
}
