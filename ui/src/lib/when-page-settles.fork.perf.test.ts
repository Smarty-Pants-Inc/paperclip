// @vitest-environment jsdom
import { QueryClient, QueryObserver } from "@tanstack/react-query";
import { expect, it, vi } from "vitest";
import { whenPageSettles } from "./when-page-settles";

it("ignores observer churn but still waits for the last active read", async () => {
  const client = new QueryClient();
  const options = { queryKey: ["sidebar"], enabled: false };
  const observer = new QueryObserver(client, options);
  const scans = vi.spyOn(client, "isFetching");
  let finishList!: (value: string) => void;
  let finishDetail!: (value: string) => void;
  const list = client.fetchQuery({ queryKey: ["messages"], queryFn: () => new Promise<string>(resolve => { finishList = resolve; }) });
  const detail = client.fetchQuery({ queryKey: ["cards"], queryFn: () => new Promise<string>(resolve => { finishDetail = resolve; }) });
  let cancel!: () => void;
  const settled = new Promise<number>(resolve => {
    cancel = whenPageSettles(client, () => resolve(client.isFetching()));
  });
  try {
    // The listener attaches after the page's two-frame paint boundary.
    await new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve())));
    expect(scans).toHaveReturnedWith(2);
    scans.mockClear();
    for (let i = 1; i <= 100; i++) observer.setOptions({ ...options, staleTime: i });
    const observerScans = scans.mock.calls.length;
    finishList("loaded");
    await list;
    expect(scans).toHaveReturnedWith(1);
    finishDetail("loaded");
    await detail;
    expect(await settled).toBe(0);
    expect(observerScans).toBe(0);
  } finally {
    cancel();
    scans.mockRestore();
    observer.destroy();
    client.clear();
  }
});
