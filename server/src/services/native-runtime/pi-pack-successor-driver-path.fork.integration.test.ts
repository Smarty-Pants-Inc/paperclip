import { rename } from "node:fs/promises";
import { expect } from "vitest";
import { processAlive, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { BAKED_PACK, DRIVER, suite, usePiBox } from "../../__tests__/helpers/pi-remote-box.js";

suite("the driver a kept Pi conversation runs after its pack moved to a declared successor", () => {
  const conversation = usePiBox();

  realProcessIt("born on the pack baked into the box: a cold start on the mapped successor runs the successor's driver, then a warm turn keeps it", async () => {
    const chat = await conversation({ born: "baked" });
    try {
      const born = await chat.send({ reply: "First answer.", pack: chat.packA });
      expect(await chat.starts()).toEqual([{ label: "A", command: `${BAKED_PACK}/${DRIVER}` }]);
      expect(born.profile.nativeProviderPackAdmission).toMatchObject({ providerPackDigest: chat.packA.digest });
      await chat.park();

      const moved = await chat.send({ reply: "Second answer.", pack: chat.packB });
      // Every record names B.
      expect(moved.profile).toMatchObject({ nativeProviderPackAdmission: { providerPackDigest: chat.packB.digest },
        nativeProviderPackAdmissionPredecessor: { runId: born.runId, providerPackDigest: chat.packA.digest, successorDigest: chat.packB.digest } });
      // And B's driver is the process that ran.
      expect(await chat.starts()).toEqual([{ label: "A", command: `${BAKED_PACK}/${DRIVER}` },
        { label: "B", command: `${chat.uploadedPack}/${DRIVER}` }]);
      const log = await chat.driverLog();
      const opened = log.find(entry => entry.event === "thread/start")!;
      const resumed = log.filter(entry => entry.event === "thread/resume");
      expect(resumed).toEqual([expect.objectContaining({ label: "B", thread: opened.thread, session: opened.thread, replies: ["First answer."] })]);
      expect(moved.profile.nativeProviderPackDriver).toEqual({ command: `${chat.uploadedPack}/${DRIVER}`,
        packRoot: chat.uploadedPack, insideAdmittedPack: true });
      expect(born.profile.nativeProviderPackDriver).toEqual({ command: `${BAKED_PACK}/${DRIVER}`,
        packRoot: BAKED_PACK, insideAdmittedPack: true });

      // A warm turn: the same process, no second launch, and the record still names the driver that runs.
      const running = log.findLast(entry => entry.event === "start")!.pid;
      const warm = await chat.send({ reply: "Third answer.", pack: chat.packB });
      const after = await chat.driverLog();
      expect(after.filter(entry => entry.event === "start")).toHaveLength(2);
      expect(after.filter(entry => entry.event === "reply").map(({ label, pid, text }) => ({ label, pid, text })).slice(1))
        .toEqual([{ label: "B", pid: running, text: "Second answer." }, { label: "B", pid: running, text: "Third answer." }]);
      expect(processAlive(running)).toBe(true);
      expect(warm.profile.nativeProviderPackDriver).toEqual(moved.profile.nativeProviderPackDriver);
      expect(await chat.transcript()).toEqual(["First answer.", "Second answer.", "Third answer."]);
      expect([born, moved, warm].map(run => run.result?.summary)).toEqual(["First answer.", "Second answer.", "Third answer."]);
    } finally { await chat.close(); }
  }, 180_000);

  realProcessIt("born on the pack baked into the box: a model that only the successor lists answers in the same conversation", async () => {
    const chat = await conversation({ born: "baked" });
    try {
      await chat.send({ reply: "First answer.", pack: chat.packA });
      await chat.park();
      const moved = await chat.send({ reply: "Second answer.", pack: chat.packB, model: "example/second", expectFailure: true });
      const log = await chat.driverLog();
      expect(log.filter(entry => entry.event === "refused").map(({ label, model }) => ({ label, model }))).toEqual([]);
      expect(moved.error).toBeNull();
      expect(moved.result).toMatchObject({ exitCode: 0, timedOut: false });
      const opened = log.find(entry => entry.event === "thread/start")!;
      expect(log.filter(entry => entry.event === "thread/start")).toHaveLength(1);
      expect(log.filter(entry => entry.event === "thread/resume")).toEqual([expect.objectContaining({ label: "B", model: "example/second",
        thread: opened.thread, session: opened.thread, replies: ["First answer."] })]);
      expect(log.filter(entry => entry.event === "reply").map(entry => entry.text)).toEqual(["First answer.", "Second answer."]);
    } finally { await chat.close(); }
  }, 180_000);

  realProcessIt("born on an uploaded pack: a cold start on the mapped successor runs the successor's driver, as before", async () => {
    const chat = await conversation({ born: "uploaded" });
    try {
      await chat.send({ reply: "First answer.", pack: chat.packA });
      await chat.park();
      const moved = await chat.send({ reply: "Second answer.", pack: chat.packB });
      expect(moved.profile).toMatchObject({ nativeProviderPackAdmission: { providerPackDigest: chat.packB.digest },
        nativeProviderPackAdmissionPredecessor: { providerPackDigest: chat.packA.digest, successorDigest: chat.packB.digest } });
      expect(await chat.starts()).toEqual([{ label: "A", command: `${chat.uploadedPack}/${DRIVER}` },
        { label: "B", command: `${chat.uploadedPack}/${DRIVER}` }]);
      const log = await chat.driverLog();
      const opened = log.find(entry => entry.event === "thread/start")!;
      expect(log.filter(entry => entry.event === "thread/resume")).toEqual([expect.objectContaining({ label: "B", thread: opened.thread,
        session: opened.thread, replies: ["First answer."] })]);
    } finally { await chat.close(); }
  }, 180_000);

  realProcessIt("a Plan-mode run starts Pi without the tools that change something, and the next Plan run and the work after it continue that conversation", async () => {
    const chat = await conversation({ born: "baked" });
    try {
      // A project, a routine or the agent itself may set the same names: in Plan mode the server's word counts.
      const configured = { PAPERCLIP_PI_DISABLED_TOOLS: '["web_search"]', PAPERCLIP_PI_READ_ONLY: "off", PAPERCLIP_PI_SUBAGENTS: "on" };
      const first = await chat.send({ reply: "First plan.", pack: chat.packA, planning: true, configured });
      await chat.park();
      const second = await chat.send({ reply: "Second plan.", pack: chat.packA, planning: true, configured });
      // Pi is still running and has only the tools of the plan. The work needs its own start.
      const work = await chat.send({ reply: "Done.", pack: chat.packA, configured });
      const log = await chat.driverLog();
      // The driver's own read-only start, and for a driver from before that setting the list it knows, with the agent's own entries.
      const readOnly = { event: "read only", readOnly: "on", disabled: ["web_search", "bash", "powershell", "edit", "write"], subagents: "off" };
      expect(log.filter(entry => entry.event === "read only")).toEqual([expect.objectContaining(readOnly), expect.objectContaining(readOnly),
        expect.objectContaining({ readOnly: "off", disabled: ["web_search"], subagents: "on" })]);
      expect(new Set(log.filter(entry => entry.event === "read only").map(entry => entry.pid)).size).toBe(3);
      const opened = log.find(entry => entry.event === "thread/start")!;
      expect(log.filter(entry => entry.event === "thread/resume")).toEqual([expect.objectContaining({ thread: opened.thread, replies: ["First plan."] }),
        expect.objectContaining({ thread: opened.thread, replies: ["First plan.", "Second plan."] })]);
      expect([first, second, work].map(run => run.result?.summary)).toEqual(["First plan.", "Second plan.", "Done."]);
    } finally { await chat.close(); }
  }, 180_000);

  realProcessIt("an older runnerd keeps the conversation's first driver and the run's record says so, until a runnerd that can move it", async () => {
    const chat = await conversation({ born: "baked" });
    try {
      await chat.send({ reply: "First answer.", pack: chat.packA, olderRunnerd: true });
      await chat.park();
      const moved = await chat.send({ reply: "Second answer.", pack: chat.packB, olderRunnerd: true });
      expect(moved.profile.nativeProviderPackAdmission).toMatchObject({ providerPackDigest: chat.packB.digest });
      expect(await chat.starts()).toEqual([{ label: "A", command: `${BAKED_PACK}/${DRIVER}` }, { label: "A", command: `${BAKED_PACK}/${DRIVER}` }]);
      expect((await chat.driverLog()).filter(entry => entry.event === "reply").map(entry => entry.text)).toEqual(["First answer.", "Second answer."]);
      expect(moved.profile.nativeProviderPackDriver).toEqual({ command: `${BAKED_PACK}/${DRIVER}`,
        packRoot: chat.uploadedPack, insideAdmittedPack: false });
      await chat.park();

      const upgraded = await chat.send({ reply: "Third answer.", pack: chat.packB });
      expect((await chat.starts()).at(-1)).toEqual({ label: "B", command: `${chat.uploadedPack}/${DRIVER}` });
      expect((await chat.driverLog()).findLast(entry => entry.event === "thread/resume")).toMatchObject({ label: "B", replies: ["First answer.", "Second answer."] });
      expect(upgraded.profile.nativeProviderPackDriver).toEqual({ command: `${chat.uploadedPack}/${DRIVER}`,
        packRoot: chat.uploadedPack, insideAdmittedPack: true });
    } finally { await chat.close(); }
  }, 180_000);

  // Whether a launch lowers the scores of the service manager and the Runner. That is only for a pack whose tools raise their
  // own score. Pack B's do, pack A's don't, where a row doesn't say otherwise.
  realProcessIt("an older runnerd, the turn when the pack moves: the first pack's driver still runs, so nothing is lowered", async () => {
    const chat = await conversation({ born: "baked", raises: "B" });
    try {
      await chat.send({ reply: "First answer.", pack: chat.packA, olderRunnerd: true });
      await chat.park();
      await chat.send({ reply: "Second answer.", pack: chat.packB, olderRunnerd: true });
      expect((await chat.starts()).map(start => start.label)).toEqual(["A", "A"]);
      expect(await chat.launches()).toEqual([false, false]);
    } finally { await chat.close(); }
  }, 180_000);

  realProcessIt("an older runnerd, the turn after the move: still nothing is lowered, until a runnerd that starts the new pack's driver", async () => {
    const chat = await conversation({ born: "baked", raises: "B" });
    try {
      await chat.send({ reply: "First answer.", pack: chat.packA, olderRunnerd: true });
      await chat.park();
      await chat.send({ reply: "Second answer.", pack: chat.packB, olderRunnerd: true });
      await chat.park();
      await chat.send({ reply: "Third answer.", pack: chat.packB, olderRunnerd: true });
      await chat.park();
      await chat.send({ reply: "Fourth answer.", pack: chat.packB });
      expect((await chat.starts()).map(start => start.label)).toEqual(["A", "A", "A", "B"]);
      expect((await chat.launches()).slice(2)).toEqual([false, true]);
    } finally { await chat.close(); }
  }, 180_000);

  realProcessIt("the default path, and the box's image has a pack of its own: only a pack that the server has itself is read", async () => {
    const chat = await conversation({ born: "baked", ownPack: true, raises: "AC", separateController: true, privatePids: true });
    try {
      await chat.send({ reply: "First answer.", pack: chat.packA, unmapped: true });
      expect(await chat.starts()).toEqual([{ label: "C", command: `${BAKED_PACK}/${DRIVER}` }]);
      expect(await chat.launches()).toEqual([false]);
      expect(await chat.driverReads()).toBe(0);
    } finally { await chat.close(); }
  }, 180_000);

  realProcessIt("a follow-up on the server's own pack, without a map of packs: both launches lower the scores", async () => {
    const chat = await conversation({ born: "baked", raises: "A" });
    try {
      await chat.send({ reply: "First answer.", pack: chat.packA, unmapped: true });
      await chat.park();
      await chat.send({ reply: "Second answer.", pack: chat.packA, unmapped: true });
      expect(await chat.launches()).toEqual([true, true]);
      expect(await chat.driverReads()).toBe(1);
    } finally { await chat.close(); }
  }, 180_000);

  realProcessIt("a follow-up after the server's pack is gone from its disk: the turn runs, with nothing lowered", async () => {
    const chat = await conversation({ born: "baked", raises: "A" });
    try {
      await chat.send({ reply: "First answer.", pack: chat.packA, unmapped: true });
      await chat.park();
      await rename(chat.packA.root, `${chat.packA.root}-gone`);
      await chat.send({ reply: "Second answer.", pack: chat.packA, unmapped: true });
      expect(await chat.transcript()).toEqual(["First answer.", "Second answer."]);
      expect(await chat.launches()).toEqual([true, false]);
    } finally { await chat.close(); }
  }, 180_000);
});
