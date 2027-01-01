import { describeEmbeddedPostgres, realProcessIt as nativeTest } from "../../__tests__/helpers/native-restart.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { heldTaskFixture, expectResumedOnce, type Held } from "../../__tests__/helpers/pi-crash-held-task.fork.js";

// The provider ended at thread/resume, before any work. The system holds the task and resumes the same conversation by
// itself. A write that decides nothing about the task leaves that plan alone; a decision about the task still ends it.
const realProcessIt = inParts(nativeTest, 2);

describeEmbeddedPostgres("a write to a task whose crashed resume the system repeats", () => {
  const heldTask = heldTaskFixture();
  const words = "Check the violet ledger";

  realProcessIt.each([
    { write: "an agent's comment that resumes the task", fault: "timeout" as const, wakes: true, act: (t: Held) => t.api("agent").post(`/api/issues/${t.issueId}/comments`)
      .send({ body: words, resume: true }) },
    { write: "an agent's update that resumes the task", wakes: true, act: (t: Held) => t.api("agent").patch(`/api/issues/${t.issueId}`)
      .send({ comment: words, resume: true }) },
    ...[{ repeats: "an empty blocker list", same: { blockedByIssueIds: [] } }, { repeats: "no policy", same: { executionPolicy: null } }].map(({ repeats, same }) => (
      { write: `an agent's update that resumes the task and repeats ${repeats}`, wakes: true, act: (t: Held) => t.api("agent").patch(`/api/issues/${t.issueId}`)
        .send({ comment: words, resume: true, ...same }) })),
    { write: "a person's comment", wakes: true, act: (t: Held) => t.api("person").post(`/api/issues/${t.issueId}/comments`)
      .send({ body: words }) },
    { write: "a person's document", wakes: false, act: (t: Held) => t.api("person").put(`/api/issues/${t.issueId}/documents/notes`)
      .send({ title: "Notes", format: "markdown", body: "The March file is there now." }) },
  ])("resumes the same conversation once after $write", async (write) => {
    const t = await heldTask("fault" in write ? write.fault : "exit");
    await t.written(await write.act(t), write.wakes);
    await expectResumedOnce(t, write.wakes);
  }, 180_000);
});
