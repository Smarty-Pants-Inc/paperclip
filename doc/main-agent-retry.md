# A person's main agent presses Retry for that person

A person can turn on one switch on their own main agent's page: **"My Smarty acts with my authority here"**. With it on
and confirmed, that agent may press Retry for the person on a stopped run of a task that is the person's. Every Retry
records who pressed it, and every reader of a Retry reads that record.

## In plain words

- Your main agent presses Retry for you only when you turned on "My Smarty acts with my authority here" on its page and
  confirmed it there. Turn it on once in each organization. A switch turned on from an older page keeps the older
  meaning (your Inbox read, cards and approvals, in a turn that your own chat message started) until you confirm.
- A `tasks:retry` grant that you saved yourself for your own main agent goes on counting until you set the switch for the
  first time, on or off. From then on only the switch decides, and saving the grant again changes nothing. A grant that
  anybody else saved for your main agent, an admin included, does not count. The switch "Can retry tasks" on your main
  agent's page shows this: it is off for a grant that somebody else saved, and greyed out once you have set your switch.
- On an agent that is **nobody's** main agent a `tasks:retry` grant counts as before, with two differences. Going on
  without the saved files is a person's own choice now, so such a press is refused. And what a person stopped or set to
  Blocked, only a person can start again: the press is refused until somebody has written on the task, pressed Retry there or
  changed its status. A grant on a main agent that you replaced counts again for that old agent, once it is nobody's main
  agent.
- Off ends the rights that the switch gives. It does not end every read: rights given another way stay.
- To stop it while it works, write in its chat. That ends its right to answer your cards and approvals in that turn. A
  new message doesn't keep it from pressing Retry. Stop ends that for the turn that is running, and turning the switch
  off ends it altogether.
- If a person stopped the work, it presses Retry only after a new message from you: in a turn that your own message
  started, sent after that Stop. It doesn't matter which person stopped it. A Pause is no Stop. While it holds, nobody's
  Retry starts anything, and when it is lifted the work goes on by itself. If somebody has started the work again since the
  Stop and that attempt broke off by itself, it presses as ever.
- If a person set the task to Blocked, the same holds: it presses only in a turn that your own newer message started. Your own
  click goes past a Blocked, as before. If the person named the tasks to wait for, the end of those decides.
- If you interrupt the work with a comment on the task, that counts as a Stop too. As a rule your comment starts the next
  attempt by itself, and if that one breaks off, your main agent presses Retry as ever. Only if none has started, write to
  your main agent.
- It presses up to 3 times a day on one task. A press that was stale or declined counts. A press the server turned away
  at the door does not count.
- It presses only from its own live run, with that run's own token. An API key of the agent does not count, also when it
  names a live run. A main agent on an adapter that gives its runs no token cannot press for you: `acpx_local`,
  `cursor_cloud`, `headless`, `hermes_gateway`, `http` and `openclaw_gateway`.
- "Accepted" is not "started". A Retry that waits (a paused agent, a busy task) is accepted and starts later. It is
  declined if the switch, the binding or the grant it was pressed by has gone by then. It ends if a newer run on the
  task has replaced it.
- It does not send your answers that a Stop gave back. If you answered a card and then stopped the work, that answer stays
  saved until you write on the task or press Retry yourself. When the server counts such answers, the result of its press
  names their number (`answersWaiting`, with one sentence, never their text), so that it can tell you. A result without a
  number doesn't say that nothing waits: some answers to a run that was stopped while it worked aren't counted.
- After any Retry, your own click included, write again in the chat for an act that needs your own word (an answer to
  your card, an Inbox read, or a restricted agent's edit of its own instructions).
- On a task that it cannot tell is yours, it leaves the Retry and says why on the task. It does not ask you to press it.
- If you have linked your main agents in two companies, a message from the other one starts a turn of this one too, and in that
  turn it may press Retry within the same limits. Stopping the link ends the messages.

## Who may press

The decision is a fact of now:

- **On anyone's current main agent** in the company (any person's preference row that names it, whatever that
  person's membership state), only the owner pass decides. One exception: a grant that the person saved for their own
  main agent decides, as a grant, until that person sets the switch for the first time. It needs that no other person's
  row names the agent too. The first setting is recorded also when it is "off" and the switch was off already.
- **On any other agent**, only a board user's `tasks:retry` grant decides, as before: the agent presses as the person
  who saved the grant.

The owner pass needs all of these (each refusal has its own code):

| # | Condition | Refusal code |
|---|---|---|
| 1 | A standard credential, the token of the agent's own running run that nobody has stopped or paused (an API key that names the run does not count), not low trust, no outside authorizer | `retry_run_not_running`, `retry_run_low_trust`, `retry_run_outside_authorizer` |
| 2 | The run's one person P, not taken from the company's default | `retry_run_not_for_person`, `retry_run_person_by_default` |
| 3 | The agent is P's current main agent, and P is an active member with a role other than viewer (decided here even when the company access gate only logs a denial) | `retry_not_persons_main_agent`, `retry_person_viewer_or_inactive` |
| 4 | P's switch is on, and P confirmed its wider meaning once | `delegation_not_enabled`, `delegation_not_confirmed` |
| 5 | The agent's own read and change of the task | the route's own answer |
| 6 | P's own read and change of the task, run for P as a member of the company (the route stays the agent's, and a stored instance admin role of P does not count) | the route's own answer |
| 7 | A plain Retry: a key and an observed run, and no other field: no model choice, no going on without the saved files, no optional mode | `retry_plain_only` |
| 8 | The cap: 3 counted presses a day on one task | `agent_task_retry_cap_reached` (429) |
| 9 | Not a person's own chat with an agent. A task from a connected chat (GitHub, Slack, Telegram or any other) is a task like any other | as before |
| 10 | The task answers to P; P can open it, by P's own access and never by an instance admin's reach; the attempt is the exact eligible one and ran for P; its agent is no other person's main agent | `task_answers_to_another_person`, `task_owner_not_shown`, `retry_person_cannot_open_task`, `retry_attempt_not_eligible`, `retry_target_is_another_persons_agent` |
| 11 | Not a scheduled retry (the person brings one forward, or an agent with their grant; the switch doesn't) | `retry_scheduled_not_delegable` |
| 12 | Not work that a person stopped or set to Blocked, unless P's own message, sent after that, started the pressing turn (the same test as for P's cards). `/stop` in a connected chat is the Stop of the person who wrote it. A Blocked that names the tasks to wait for doesn't count: the end of those decides | `retry_stopped_by_person`, `retry_blocked_by_person` |

On the grant path a grant that stopped counting after the press passed the door (the agent became someone's main agent, or
its person set the switch) is refused with `retry_grant_on_main_agent`. The grant path is plain-only. It brings a
scheduled retry forward, as before.

**A person's Stop and a person's Blocked hold against a grant, too,** also for a person's own main agent before the first
setting. The press is refused with `retry_stopped_by_person` or `retry_blocked_by_person` and the words "A person stopped this.
Only a person can start it again." It doesn't matter which person it was, or who saved the grant. What counts as a Stop and as a
Blocked is the same as in condition 12. What opens the task again is wider: anything that any person does there afterwards.

- **A message on the task.** Not the comment that came in the same save as the Blocked: it says why.
- **Their own Retry.**
- **A change of the status** to "to do", "in progress" or "in review". One that puts the task aside (Blocked, the backlog, done,
  cancelled) opens nothing, and neither does the "to do" that the Stop of a waiting run leaves behind.

It is asked at the door, under the task's lock, and before a waiting press starts. A press that the door refuses for this
doesn't count against the three a day. It leaves one row in the activity list, and no card and no message.

**A task answers to P** when it names P as its responsible member, or is P's own chat, and no column names another
person, the person assignee included. An empty column is no conflict. An assignment to P alone is no reason, and neither
is the task's creator, a project's decision owner or the company's default.

It is decided on the task **as it stands at the moment of the press**, and again at admission and before a delayed
dispatch. How the task came to name P is not asked. So two tasks count that were someone else's before:

- **A task that a run filled in.** A run that starts on a task with no responsible member writes in the person it runs
  for. When nothing else names one, that is the company's default person. The first run ran for that person only by
  default, so its Retry is refused; a Retry of a later run passes, if that person's own main agent presses it.
- **A task that another person was taken off.** P is the responsible member and K was its assignee. Once K's assignment is
  cleared, no column names K any more, and a Retry of the next stopped run passes.

**P must be able to open the task.** A task can name P as its responsible member and be in a private channel that P is
not in, while P's main agent can read it. The press is refused there. At the door the answer is the same as for a task
that does not exist; when P loses the read after the door, the press is refused at admission, or does not start.

Conditions 3, 4 and 10 to 12 are read again under the task's lock when the Retry is admitted. Before a delayed dispatch
the original basis is read again (the same switch and binding, or the same grant and grantor), and a Retry whose basis
has gone is declined with `retry_delegation_ended`; no run starts and nothing is counted again. P's right to change the
task is read before that, as at the door, and a press without it is declined with `retry_authority_denied`.

For condition 12 the dispatch asks only whether a person has stopped the attempt, or set the task to Blocked, since the Retry
was accepted. A later message
of P's, or the end of the pressing turn, doesn't take an accepted Retry back.

A waiting Retry starts only by that dispatch. The end of another run on the task never starts it, and no other request
is saved inside it. On a task from a connected chat the chat starts the Retry, by a wake of its own, and the same holds: the
chat reads the basis again first. If the chat can't repeat the request and the Retry would go on from the saved work instead,
the basis is read before that, too. When it has gone, the Retry ends, and messages that it had taken along wait by themselves again. A message that comes before the dispatch gets its own run if the task's queue starts it first; if it still
waits at the dispatch, it goes along in the Retry's run. When a newer run has replaced the stopped one, the Retry ends with
`task_retry_superseded`, at that run's end or at the dispatch, before the other checks.

**Whose name the run works in.** P's, as a rule. In some cases it is another person's. For example, the run takes along a
message that somebody else wrote on the task, before the press or after it, and then works for the writer of that message.
That holds for one that is saved before the dispatch and for one that comes while the run waits for its agent. A Retry that
joins a start already waiting on the task works for the person of that start. The person's own click on Retry ends the same
way. The records still say that the agent pressed, for P.

**When the server has planned its own repeat.** If the server had already planned its own repeat of a fallen start, a
person's own Retry takes that over, and it runs for the person whose start had fallen. An agent's press by a grant does
the same, as before. A main agent's press by the switch is refused with `retry_scheduled_not_delegable`, and the repeat stays
planned.

## The record of who pressed

Every Retry's receipt carries `pressedBy`, set by the route and never by a request body:

- `{ kind: "agent", agentId, runId, forUserId, basis: "switch" | "grant", grantId? }` for an agent's press;
- `{ kind: "person", forUserId }` for a person's own press.

A receipt with no `pressedBy` is from before this change and reads **"unknown"**, never as a person's press.

The three outcomes stay apart:

- **Pressed:** the count row `issue.retry_requested_by_agent`, with `forUserId`, `basis` and the observed run.
- **Accepted:** 202 with the receipt.
- **Started:** only a run seen to start.

`issue.retry_press_outcome` records each counted press's outcome (accepted, joined, saved result, stale, refused with its
code, or error), and a grant's press that the door refused for a person's Stop or Blocked. `issue.retry_requested` names the
agent as its actor, for P. A replay answers only the same presser, person, key and exact request, before the cap; it never
counts, admits, dispatches or brings anything forward again. It doesn't call a press accepted that was declined since, or that
ended without starting a run: then it answers 200 with `accepted: false` and the reason.

## The readers

Who pressed is read only from the run's own start: the run's own dispatch wake and the receipt it names, for the same
requester. A connected chat's own wake carries the author of the message instead, and names the receipt in its payload; the
receipt names that wake, too. A context copied from an earlier run is history only. The readers of the Retry records, by what they read:

| Class | Readers | What changes |
|---|---|---|
| Authority (who may act) | 26 | An agent's press, an automatic Retry and an old record never count as the person's own act |
| Who pressed (display and order) | 28 | An agent's press reads as the agent's, for the person; an automatic Retry reads as automatic; an old record reads "unknown" |
| Both | 8 | Both of the above |
| Neither | 36 | No change |

The person-only readers include the run view, the task's swarm restart, the returned Retry after a Stop and its saved
cutoffs, "a person asked" for a held task, the pause's person's-wake rule, the back-off and keep exceptions,
participation, the deferred-receipt priority, the person-origin order, the automatic-run brake and the failed-run
notice.

**No Retry makes a run "started by the person's own new message"**: not a delayed, joined, replayed, continued,
recovered or automatic Retry, and not the person's own click. Card answers, the Inbox read and a **restricted** agent's
edits of its own instructions all take the same origin test. An agent that is not restricted never needed it for such an
edit, and nothing changes for it.

For a restricted agent the instruction reader no longer follows retry links: after any Retry the person writes again
before the agent may edit its own instructions. This takes away a right the person had before. The same test also refuses
its edit in a turn that a connected assistant, a limited key or a support login started, in a turn started by a message
with no record of the sign-in that sent it, and while the agent's session in the chat has a goal,
unless the record shows that it ended before the turn. A turn that a
message was steered into was refused before, and still is.

Unchanged: the low-trust exact-task authority a person's direction gives. It covers only the same task and the same
agent, only ancestors that were not cancelled and only task (`issue.*`) provenance, and a Retry's own wake does not
make it.

## The account of one Retry by an agent

| # | The account says |
|---|---|
| 1 | `POST /issues/:id/retry`, the agent's branch. Body: `idempotencyKey` and `observedRunId` only. Closed: `modelCorrection`, `retryAction`, `withoutSavedFiles`, bringing a scheduled retry forward by the switch |
| 2 | Gates, in order: the scoped-key test, the own-run test, the owner pass conditions 1 to 4, the agent's own read and change, P's read and change run for P, plain-only, the chat refusals, whose task and the attempt, the count. The grant path keeps its own gates |
| 3 | Decider: P's decision (the switch). Principal: P. Executor: the pressing agent and its run. Beneficiary: the task's assignee. Original author: unchanged |
| 4 | The receipt has P as its requester, and `pressedBy`. The dispatched run's context has `taskRetryPressedBy` (display only). The retried run's person is P, and it has no retry link |
| 5 | `issue.retry_requested`: actor the agent, for P, with `pressedBy`. The count row and the outcome row |
| 6 | The run view says "<agent> pressed Retry on the failed run, for <person>", and "accepted, not started yet" while it waits, or that it was declined and started nothing, and why. The task feed shows the agent, for P |
| 7 | The dispatch and the retried run. A later run is not started by the press. Nothing is delivered outside |
| 8 | The codes above. A refusal at the door writes nothing, except a grant's for a person's Stop or Blocked: that leaves an outcome row, with no key. A refusal after the count row leaves the count row and the outcome row |
| 9 | The answer returns the receipt's fields and the task's interruption presentation, as to a person. It returns no task content and sends nothing to a provider. Nothing is redacted from it, because it holds nothing of the task beyond what the pressing agent may already read. The pressing run gets it as a tool result, which stays in that run's own trace and saved output as any tool result does. The retried run starts with the task's ordinary context and keeps its own trace, saved output and artifacts. Nothing of the press is written to any memory |
| 10 | The binding, the switch and its confirmation, the task's ownership, that P can open the task, the attempt and the target are read again under the task's lock, and before a delayed dispatch |
| 11 | The agent's own stops and key apply, and its own access is unchanged. It starts another agent's run again, so the task must answer to P and the target must be nobody else's main agent |
| 12 | The press itself sends nothing out. On a task from a connected chat the restarted run may answer there, as after the person's own click, and the chat's own admission decides whether it still may |
