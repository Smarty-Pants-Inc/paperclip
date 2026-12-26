import { expect } from "vitest";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { heldTaskFixture, minutes, timer, type Held } from "../../__tests__/helpers/pi-crash-held-task.fork.js";

describeEmbeddedPostgres("decisions that end recovery of a crashed conversation", () => {
  const heldTask = heldTaskFixture();

  realProcessIt.each([
    { decision: "lets the task wait for another one", act: async (t: Held) => {
      const other = await t.api("person").post(`/api/companies/${t.companyId}/issues`).send({ title: "Get the March file", status: "backlog" });
      return t.api("person").patch(`/api/issues/${t.issueId}`).send({ blockedByIssueIds: [other.body.id] });
    } },
    { decision: "sets a timer and changes the review limit in the same update", act: (t: Held) => t.api("person").patch(`/api/issues/${t.issueId}`)
      .send({ executionPolicy: { ...timer(minutes(30)), maxReviewRounds: 3 } }) },
    { decision: "gives the task to nobody", act: (t: Held) => t.api("person").patch(`/api/issues/${t.issueId}`).send({ assigneeAgentId: null, status: "todo" }) },
    { decision: "closes the task", act: (t: Held) => t.api("person").patch(`/api/issues/${t.issueId}`).send({ status: "cancelled" }) },
    { decision: "parks the task", act: (t: Held) => t.api("person").patch(`/api/issues/${t.issueId}`).send({ status: "backlog" }) },
  ])("starts nothing when a person $decision", async ({ act }) => {
    const t = await heldTask();
    await t.written(await act(t), false);
    expect(await t.recovered()).toHaveLength(2);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
  }, 180_000);
});
