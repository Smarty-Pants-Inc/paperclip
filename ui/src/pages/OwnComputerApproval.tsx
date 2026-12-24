import type { ReactNode } from "react";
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
export function OwnComputerApproval({ computerName, organizationName, command, canApprove, busy, error, onAllow, onRefuse }: {
  computerName: string; organizationName: string; command: string; canApprove: boolean; busy: "allow" | "refuse" | null;
  error?: string; onAllow: () => void; onRefuse: () => void;
}) {
  const program = ownComputerProgram(command);
  return (
    <div className="mx-auto max-w-xl py-10">
      <Card className="block p-6">
        <h1 className="text-xl font-semibold">Let {computerName} work for {organizationName}?</h1>
        <p className="mt-2 text-sm text-muted-foreground">
          You asked for this by pasting a line on this Mac. If that wasn&apos;t you, press Don&apos;t allow.
        </p>

        <Section title="What it will do">
          <ul className="list-disc space-y-1 pl-5">
            <li>Do the work you give your Smarty, using your {program.name}. This counts toward your {program.account} plan&apos;s limits. If you turned on paid extra usage at {program.account}, it can use that too.</li>
            <li>Work in one folder on this Mac, named &quot;{organizationName}&quot;.</li>
            <li>Work in the background while your Mac is on, even when this page is closed.</li>
            <li>Save your chats, the results and a record of the work in {organizationName}.</li>
          </ul>
        </Section>

        <Section title="What it never does">
          <ul className="list-disc space-y-1 pl-5">
            <li>Work for anyone else. Teammates can&apos;t use your Mac or your plan.</li>
            <li>Open your files outside that folder.</li>
            <li>Use your email, calendar or other apps. For GitHub, it asks you first.</li>
            <li>See your {program.account} password or sign-in.</li>
          </ul>
        </Section>

        <Section title="How to stop it">
          <p>
            Press Pause under your Smarty&apos;s name. Work stops within 10 seconds while your Mac is online.
            Disconnect removes this Mac from {organizationName}. The folder stays yours.
          </p>
          <p className="mt-3">Like any AI, it can make mistakes. Don&apos;t keep your only copy of anything in that folder.</p>
        </Section>

        {error && <p role="alert" className="mt-4 text-sm text-destructive">{error}</p>}
        {!canApprove && <p className="mt-4 text-sm text-destructive">You do not have access to the requested organization.</p>}

        <div className="mt-5 flex gap-3">
          <Button onClick={onAllow} disabled={!canApprove || busy !== null}>{busy === "allow" ? "Allowing..." : "Allow"}</Button>
          <Button type="button" variant="outline" onClick={onRefuse} disabled={busy !== null}>Don&apos;t allow</Button>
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
