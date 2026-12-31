import { useEffect, useRef, useState, type FormEvent } from "react";
import { authApi } from "@/api/auth";
import { codeOf, linkRequest, reasonFor, type Account, type AccountLink, type Choice, type Company, type LinkPage } from "@/api/person-links";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { foreignText, wrapped } from "@/lib/person-link-text";

type Visit = { id: string; challenge: string };
type Preview = { id: string; peer: string; other: Account; companies: Company[]; deadline: string };
/** `reason` is a code. The page that shows it has its own sentence for each one that it knows. */
type Ticket = Choice & { claimToken?: string; reason?: string };
type Hop =
  | { step: "visit"; peer: string; round: string; deadline: string }
  | { step: "bind"; round: string; visit: Visit; deadline: string }
  | { step: "read"; id: string; code: string; companies: Company[]; deadline: string }
  | { step: "return"; id: string; tickets: Ticket[]; labels: Company[] };

function go(peer: string, next: Hop) {
  // Only navigate to an origin already checked by our own server. Fragments
  // are stripped immediately at arrival; never persist them in browser storage.
  if (new URL(peer).origin !== peer || !/^https?:/.test(peer)) throw Error("Invalid server address.");
  location.replace(peer + "/link-accounts#" + encodeURIComponent(JSON.stringify(next)));
}

const identity = (server: string, user: Account) => (
  <div className="rounded-lg border p-3">
    <div className={wrapped}><strong><bdi>{foreignText(user.name)}</bdi></strong> · <bdi>{foreignText(user.email)}</bdi></div>
    <div className={wrapped + " text-sm text-muted-foreground"}>{server} · <bdi>{foreignText(user.id)}</bdi></div>
  </div>
);

const resultNames = {
  linked: "Linked", waiting: "Waiting for confirmation", failed: "Not linked", ended: "Ended",
  key_changed: "The other server’s key has changed. Whoever runs this server needs to renew trust.",
  unavailable: "This server doesn’t link with that server now.",
};

const limit = 64;

export default function PersonLinks() {
  const [page, setPage] = useState<LinkPage>();
  const [preview, setPreview] = useState<Preview>();
  const [address, setAddress] = useState("");
  const [message, setMessage] = useState("");
  const [results, setResults] = useState<string[]>([]);
  const [busy, setBusy] = useState(true);
  const [showAll, setShowAll] = useState(false);
  const [failed, setFailed] = useState(false);
  const started = useRef(false);
  const total = (page?.companies.length ?? 0) * (preview?.companies.length ?? 1);
  const [count, setCount] = useState<number>();
  const selected = count ?? Math.min(total, limit);
  const [now, setNow] = useState(Date.now);
  const waiting = page?.links.filter(link => link.state === "waiting" && !link.canUnlink) ?? [];
  const nextDeadline = Math.min(...waiting.map(link => Date.parse(link.deadline)).filter(time => time > now));
  useEffect(() => {
    if (!Number.isFinite(nextDeadline)) return;
    const timer = window.setTimeout(() => setNow(Date.now()), Math.max(0, nextDeadline - Date.now()));
    return () => window.clearTimeout(timer);
  }, [nextDeadline]);
  const canUndo = (link: AccountLink) => link.state !== "waiting" || link.canUnlink || Date.parse(link.deadline) <= now;

  async function load() {
    const data = await linkRequest<LinkPage>();
    setPage(data);
    return data;
  }

  async function arrive() {
    const fragment = location.hash.slice(1);
    history.replaceState(history.state, "", location.pathname);
    const local = await load();
    if (!fragment) return;
    const hop: Hop = JSON.parse(decodeURIComponent(fragment));
    if (hop.step === "visit") {
      const { round, peer, deadline } = hop;
      const visit = await linkRequest<Visit>("visit", { round, peer, deadline });
      setMessage("Returning to " + peer + " to check this browser…");
      go(peer, { step: "bind", round, visit, deadline });
    } else if (hop.step === "bind") {
      const { round, visit } = hop;
      const answer = await linkRequest<{ code: string; peer: string; companies: string[]; deadline: string }>("bind", { round, ...visit });
      const companies = local.companies.filter(c => answer.companies.includes(c.id));
      setMessage("Continuing to " + answer.peer + "…");
      go(answer.peer, { step: "read", id: visit.id, code: answer.code, companies, deadline: answer.deadline });
    } else if (hop.step === "read") {
      const { id, code, companies, deadline } = hop;
      const data = await linkRequest<{ account: Account; other: Account; peer: string }>("read", { id, code });
      if (data.account.id !== local.account.id || !Array.isArray(companies) || companies.length > 64) throw Error();
      setPreview({ id, other: data.other, peer: data.peer, companies, deadline });
    } else if (hop.step === "return") {
      const link = local.links.find(l => l.id === hop.id);
      if (!link || link.state !== "linked") {
        setMessage(link ? resultNames[link.state] : "Result unavailable — check on a server of this link.");
        return;
      }
      const rows: string[] = [];
      for (const { local: here, remote } of link.companies) {
        const label = (local.companies.find(c => c.id === here)?.name ?? here) + " ↔ " +
          foreignText(hop.labels.find(c => c.id === remote)?.name ?? remote);
        const ticket = hop.tickets.find(c => c.local === remote && c.remote === here);
        if (!ticket?.claimToken) {
          rows.push(label + ": " + (reasonFor(ticket?.reason) ?? "Not linked."));
          continue;
        }
        try {
          await linkRequest("redeem", { id: link.id, local: here, remote, claimToken: ticket.claimToken });
          rows.push(label + ": Linked");
        } catch (error) {
          rows.push(label + ": " + (error instanceof Error ? error.message : "Not linked."));
        }
      }
      setResults(rows);
      await load();
    } else throw Error();
  }

  useEffect(() => {
    if (started.current) return;
    started.current = true;
    void arrive().catch(() => {
      setFailed(true);
      setMessage("Could not verify this browser and account. Check that you’re signed in here and started on the other server in this browser.");
    }).finally(() => setBusy(false));
  }, []);

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!page || busy || selected > limit) return;
    const form = new FormData(event.currentTarget);
    setBusy(true);
    try {
      const account = page.account.id;
      if (!page.fresh) {
        await authApi.signInEmail({ email: page.account.email, password: String(form.get("password")) });
        const check = await linkRequest<LinkPage>();
        if (check.account.id !== account || !check.fresh) throw Error();
      }
      if (!preview) {
        const entered = new URL(address.trim());
        if (entered.username || entered.password || entered.search || entered.hash || entered.pathname !== "/") throw Error();
        const peer = entered.origin;
        const result = await linkRequest<{ round: string; deadline: string }>("start", {
          peer, account, companies: form.getAll("company"),
        });
        setMessage("Continuing to " + peer + "…");
        go(peer, { step: "visit", peer: location.origin, round: result.round, deadline: result.deadline });
        return;
      }
      const { id, other, peer } = preview;
      if (!form.has("account")) return await cancel();
      const companies = form.getAll("company").map(value => JSON.parse(String(value)) as Choice);
      const result = await linkRequest<AccountLink>("confirm", { id, account, other: other.id, companies });
      if (result.state !== "linked") {
        setMessage(result.reason ?? resultNames[result.state]);
        setPreview(undefined);
        setCount(undefined);
        await load();
        return;
      }
      const tickets: Ticket[] = [];
      for (const { local, remote } of result.companies) {
        try {
          const code = await linkRequest<{ claimToken: string }>("claim", { id, local, remote });
          tickets.push({ local, remote, claimToken: code.claimToken });
        } catch (error) {
          tickets.push({ local, remote, reason: codeOf(error) });
        }
      }
      const labels = page.companies.filter(c => tickets.some(t => t.local === c.id));
      setMessage("Returning to " + peer + "…");
      go(peer, { step: "return", id, tickets, labels });
    } catch {
      setMessage("Could not establish this link. Check your sign-in, the address and whether both servers allow links.");
    } finally { setBusy(false); }
  }

  async function cancel(change = false) {
    if (!preview) return;
    await linkRequest("cancel", { id: preview.id });
    if (change) {
      await authApi.signOut();
      location.replace("/auth");
    } else {
      setPreview(undefined);
      setCount(undefined);
      setMessage("Cancelled. This server made no link in this round.");
    }
  }

  async function undo(ids: string[]) {
    setBusy(true);
    try {
      for (const id of ids) await linkRequest("unlink", { id });
      setShowAll(false);
      setResults([]);
      setMessage("Unlinked here. We’ll notify the other server even if it’s offline.");
    } catch { setMessage("Could not unlink. Sign in again on this server and try again."); }
    finally { await load(); setBusy(false); }
  }

  return (
    <main className="mx-auto max-w-xl space-y-5 px-5 py-10 text-foreground">
      <h1 className="text-2xl font-semibold tracking-tight">Link my accounts</h1>
      {message && <p role="status">{message}</p>}
      {busy && <p aria-live="polite">Checking your accounts…</p>}
      {failed && <p><a href="/auth" className="underline">Sign in here</a> or <a href="/link-accounts" className="underline">start again</a>.</p>}
      {page && !failed && <>
        {identity(location.origin, page.account)}
        {!page.enabled ? <p>Links are off. An instance admin can turn them on.</p> :
          <form className="space-y-4" onSubmit={submit}>
            {preview ? <>
              {identity(preview.peer, preview.other)}
              {preview.other.email !== page.account.email && <p>These email addresses are different.</p>}
              <p>Confirm by {new Date(preview.deadline).toLocaleTimeString()}. You’ll return to {preview.peer}.</p>
              <label className="block"><input type="checkbox" name="account" defaultChecked /> Link these two accounts</label>
            </> : <label className="block">Other server address
              <Input required type="url" placeholder="https://…" value={address} onChange={e => setAddress(e.target.value)} />
            </label>}
            <fieldset className="space-y-2" onChange={event => {
              const form = event.currentTarget.form;
              if (form) setCount(new FormData(form).getAll("company").length);
            }}>
              <legend className="mb-2 font-medium">{preview ? "Let the main agents in these companies send each other messages" : "Companies to include"}</legend>
              {total > limit && <p role="status">
                Choose up to {limit}. {selected} selected · {total - selected} left out.
                {selected > limit && " Uncheck some to continue."}
              </p>}
              {page.companies.map((c, i) => preview ? preview.companies.map((remote, j) => (
                <label key={c.id + remote.id} className={"block " + wrapped}>
                  <input type="checkbox" name="company" value={JSON.stringify({ local: c.id, remote: remote.id })} defaultChecked={i * preview.companies.length + j < limit} className="peer" /> {c.name} ↔ <bdi>{foreignText(remote.name)}</bdi>
                  <span className="text-muted-foreground peer-checked:hidden"> (left out)</span>
                </label>
              )) : <label key={c.id} className="block"><input type="checkbox" name="company" value={c.id} defaultChecked={i < limit} className="peer" /> {c.name}
                <span className="text-muted-foreground peer-checked:hidden"> (left out)</span></label>)}
              <p className="text-sm text-muted-foreground">With no companies selected, only your accounts are linked.</p>
            </fieldset>
            {!page.fresh && <label className="block">Password for {page.account.email} on {location.host}
              <Input autoComplete="username" value={page.account.email} type="hidden" readOnly />
              <Input required type="password" name="password" autoComplete="current-password" />
            </label>}
            <Button type="submit" disabled={busy || selected > limit}>{page.fresh ? "Link" : "Sign in and link"}</Button>
            {preview && <div className="flex flex-wrap gap-2">
              <Button type="button" variant="outline" onClick={() => void cancel()}>Cancel the round</Button>
              <Button type="button" variant="outline" onClick={() => void cancel(true)}>Use another account</Button>
            </div>}
          </form>}
        {results.map((result, i) => <p key={i} className={wrapped}>{result}</p>)}
        {page.links.length > 0 && <section className="space-y-3 border-t pt-4">
          <h2 className="text-lg font-medium">Your account links</h2>
          {page.links.map(link => <div className="space-y-2" key={link.id}>
            <p>{resultNames[link.state]}</p>
            {link.peer && link.other && identity(link.peer, link.other)}
            {!canUndo(link) ? (
              <Button variant="outline" disabled={busy} onClick={async () => {
                await linkRequest("cancel", { id: link.id });
                setMessage("Waiting for the deciding server. A confirmed link stays linked.");
                await load();
              }}>Cancel pending link</Button>
            ) : <Button variant="outline" disabled={busy} onClick={() => void undo([link.id])}>Unlink</Button>}
          </div>)}
          {showAll ? <>
            <p>Unlink this login from every account above, including the company links made with it?</p>
            <Button variant="destructive" disabled={busy || !page.links.every(canUndo)} onClick={() => void undo(page.links.map(l => l.id))}>Confirm unlink all</Button>
          </> : <Button variant="outline" onClick={() => setShowAll(true)}>Unlink this account from everything</Button>}
        </section>}
        {page.legacy.map(link => <section key={link.id} className="space-y-2 border-t pt-4">
          <p>{link.company} ↔ {link.peer} · {link.remote}</p>
          <p>This earlier company link has no account link. You can stop it here.</p>
          <Button variant="outline" disabled={!!link.stopped} onClick={async () => {
            await linkRequest("stop", {}, "/api/companies/" + link.companyId + "/primary-agent-links/me/" + link.id);
            await load();
          }}>{link.stopped ? "Stopped" : "Stop"}</Button>
        </section>)}
      </>}
    </main>
  );
}
