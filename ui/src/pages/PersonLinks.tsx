import { useEffect, useRef, useState, type FormEvent } from "react";
import { ApiError } from "@/api/api-error";
import { authApi } from "@/api/auth";
import { codeOf, linkRequest, reasonFor, type Account, type AccountLink, type Choice, type Company, type LinkPage } from "@/api/person-links";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { companyMark, foreignText, marked, wrapped } from "@/lib/person-link-text";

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

const labelOf = (id: string, companies: Company[]) => {
  const company = companies.find(c => c.id === id);
  return company ? company.name + companyMark(company) : id;
};
/** A company on the other server. Only the browser brings its name, so a later visit has just the ID. */
const foreignLabel = (id: string, companies: Company[]) => {
  const company = companies.find(c => c.id === id);
  return company ? foreignText(company.name) + companyMark(company) : foreignText(id);
};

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
/** How long the page waits before it looks again whether the other server has answered. */
const lookAgainMs = 3_000;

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
  // The link whose press got no answer yet. This page goes on with it as soon as the servers have settled it.
  const pressed = useRef<string>(undefined);
  const [looks, setLooks] = useState(0);
  /** The other server's companies of this round, while the page is open. */
  const [known, setKnown] = useState<Company[]>([]);
  const waiting = page?.links.filter(link => link.state === "waiting" && !link.canUnlink) ?? [];
  /** The companies he chose whose link doesn't stand, though the accounts are linked. One that he has left since doesn't count. */
  const left = (link: AccountLink) => link.state !== "linked" ? [] : link.companies.filter(({ local, linked }) => !linked && page?.companies.some(c => c.id === local));
  const unfinished = page?.links.filter(link => link.canFinish && left(link).length) ?? [];
  const nextDeadline = Math.min(...[...waiting, ...unfinished].map(link => Date.parse(link.deadline)).filter(time => time > now));
  useEffect(() => {
    if (!Number.isFinite(nextDeadline)) return;
    const timer = window.setTimeout(() => setNow(Date.now()), Math.max(0, nextDeadline - Date.now()));
    return () => window.clearTimeout(timer);
  }, [nextDeadline]);
  const stillWaiting = waiting.some(link => Date.parse(link.deadline) > now);
  useEffect(() => {
    if (busy || failed || !(stillWaiting || pressed.current)) return;
    const timer = window.setTimeout(() => void lookAgain().catch(stopIfSignedOut).finally(() => setLooks(n => n + 1)), lookAgainMs);
    return () => window.clearTimeout(timer);
  }, [busy, failed, stillWaiting, looks]);
  const canUndo = (link: AccountLink) => link.state !== "waiting" || link.canUnlink || Date.parse(link.deadline) <= now;

  async function load() {
    const found = await linkRequest<LinkPage>(), data = { ...found, companies: marked(found.companies) };
    setPage(data);
    return data;
  }

  function waitFor(id: string) {
    pressed.current = id;
    setMessage("Waiting for confirmation. This page goes on by itself.");
  }

  /** In another tab he can sign out, or in as somebody else. Then this page can't go on, and it says so. Any other failure passes. */
  function stopIfSignedOut(error: unknown) {
    if (!(error instanceof ApiError && error.status === 403)) return;
    pressed.current = undefined;
    setFailed(true);
    setMessage("You’re no longer signed in here with that account. Sign in again and open this page to see whether the link was made.");
  }

  /** The servers settle a waiting link by themselves. Then the companies of that press are linked too, as after an answer at once. */
  async function lookAgain() {
    const data = await load();
    if (data.account.id !== page?.account.id) throw new ApiError("Another account", 403, null);
    const link = data.links.find(l => l.id === pressed.current);
    if (link?.state === "waiting" && !link.canUnlink) return;
    if (pressed.current) setMessage(!link ? resultNames.failed : link.state === "linked" ? "" : resultNames[link.state]);
    else if (!data.links.some(l => l.state === "waiting")) setMessage("");
    pressed.current = undefined;
    if (link?.state === "linked" && link.canFinish && link.companies.some(c => !c.linked)) await finish(link, data.companies);
  }

  /** Makes the codes for the companies that aren't linked yet, and takes them to the other server, which uses them. */
  async function bring(link: AccountLink, companies: Company[]) {
    const tickets: Ticket[] = [];
    for (const { local, remote, linked } of link.companies) {
      if (linked) continue;
      try {
        const code = await linkRequest<{ claimToken: string }>("claim", { id: link.id, local, remote });
        tickets.push({ local, remote, claimToken: code.claimToken });
      } catch (error) {
        tickets.push({ local, remote, reason: codeOf(error) });
      }
    }
    setMessage("Continuing to " + link.peer + "…");
    go(link.peer!, { step: "return", id: link.id, tickets, labels: companies.filter(c => link.companies.some(l => l.local === c.id)) });
  }

  async function finish(link: AccountLink, companies: Company[]) {
    setBusy(true);
    try { await bring(link, companies); } catch { setMessage("Could not link these companies. Check your sign-in and try again."); } finally { setBusy(false); }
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
      setKnown([hop.labels].flat().filter(Boolean));
      if (link?.state === "waiting") return waitFor(link.id);
      if (!link || link.state !== "linked") {
        setMessage(link ? resultNames[link.state] : "Result unavailable — check on a server of this link.");
        return;
      }
      const rows: string[] = [];
      for (const { local: here, remote, linked } of link.companies) {
        const label = labelOf(here, local.companies) + " ↔ " + foreignLabel(remote, hop.labels);
        const ticket = hop.tickets.find(c => c.local === remote && c.remote === here);
        if (linked && !ticket) {
          rows.push(label + ": Linked");
          continue;
        }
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
      const { id, other } = preview;
      if (!form.has("account")) return await cancel();
      const companies = form.getAll("company").map(value => JSON.parse(String(value)) as Choice);
      const result = await linkRequest<AccountLink>("confirm", { id, account, other: other.id, companies });
      if (result.state !== "linked") {
        setKnown(preview.companies);
        setPreview(undefined);
        setCount(undefined);
        if (result.state === "waiting") {
          waitFor(id);
          // The servers may have settled it by now. If this look fails, the next one follows like any other.
          await lookAgain().catch(stopIfSignedOut);
          return;
        }
        setMessage(result.reason ?? resultNames[result.state]);
        await load();
        return;
      }
      await bring(result, page.companies);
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
    pressed.current = undefined;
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
                  <input type="checkbox" name="company" value={JSON.stringify({ local: c.id, remote: remote.id })} defaultChecked={i * preview.companies.length + j < limit} className="peer" /> {labelOf(c.id, page.companies)} ↔ <bdi>{foreignLabel(remote.id, preview.companies)}</bdi>
                  <span className="text-muted-foreground peer-checked:hidden"> (left out)</span>
                </label>
              )) : <label key={c.id} className={"block " + wrapped}><input type="checkbox" name="company" value={c.id} defaultChecked={i < limit} className="peer" /> {labelOf(c.id, page.companies)}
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
            {left(link).length > 0 && <div className="space-y-2">
              <p>These companies aren’t linked:</p>
              {left(link).map(({ local, remote }) => <p key={local + remote} className={wrapped}>{labelOf(local, page.companies)} ↔ <bdi>{foreignLabel(remote, known)}</bdi></p>)}
              {link.canFinish && Date.parse(link.deadline) > now
                ? <Button disabled={busy} onClick={() => void finish(link, page.companies)}>Finish linking the companies</Button>
                : <p>To link them, press Unlink. Then link the accounts again.</p>}
            </div>}
            {!canUndo(link) ? (
              <Button variant="outline" disabled={busy} onClick={async () => {
                pressed.current = undefined;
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
