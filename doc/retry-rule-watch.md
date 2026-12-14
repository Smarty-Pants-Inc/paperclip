# Retry rule: the watch record

The retry rule says that after a failed review the next attempt at a change goes to
another provider, one usable step up where there is one. This build only records
what the rule would do. It starts, wakes, comments on and reassigns nobody. Turn it on
with `PAPERCLIP_RETRY_RULE_MODE=watch` and the variables in
[environment variables](../docs/deploy/environment-variables.md).

## What is recorded

- **Epochs.** One open epoch per company, opened and ended by the controller at
  startup and resume when the configuration changes. Each epoch keeps its
  configuration and digest. A row is written only while its epoch is open and only by
  an instance whose own configuration digest matches the epoch's. Rows of an ended
  epoch are never written again.
- **Hand-ins.** A writer declares a pushed head as handed in for review:
  `POST /api/issues/{id}/work-products` with a `github` `commit` product and a
  `handIn` field: `{pullRequestUrl, branch, treeSha?, repairsHeadSha?}`. The server
  checks it in the same transaction as the product. `repairsHeadSha` names the
  handed-in head whose failed review this head repairs. Only a named repair of the
  latest attempt's processed failure opens the next attempt for the same writer. The
  201 response gains
  `handIn: {state: recorded | duplicate | quarantined | not_recorded, reason?, id?, generation?}`.
  A quarantined hand-in is kept with its reason and never affects a change. A failure
  to record never fails the product write. PATCH, DELETE and imports never record a
  hand-in.
- **Verdicts.** A processed Paperclip Review assessment on a head of the pull request,
  staged inside the epoch, from the pinned App, repository, base and threshold, on an
  automatic review. `failure` closes. `success`, `neutral` and `action_required` are
  observed only.
- **Attempts.** A new attempt opens for another writer, or for a named repair. An
  attempt closes `failed` once, at its lowest failing head, by a guarded write. It
  closes only when every earlier head of it, and every earlier attempt, is settled. A
  writer change leaves the earlier attempt `ending`, which is not an outcome.
- **The choice.** On close, `choice.line` says what the rule would do, for example
  `would hold: no other provider usable at or above rung 2 (...)`.
  `choice_inputs` holds everything the choice read. A missing or unverified ladder
  writes a line that starts with `degraded:` and is not evidence of the policy.

A change with two writer tasks or two claims on one head is flagged `contested` and
is no longer scored. A later failure on a head before the close point flags
`order_anomaly`. Neither flag rewrites a close. Exclude flagged changes from trusted
figures.

## Read-back

```sql
-- One row per bound head, with what is known about it (company and epoch scoped).
with heads as (
  select c.company_id, c.epoch_id, c.id as change_id, c.repository, c.pull_number, c.flags,
         h.generation, h.head_sha, h.agent_id, h.requested_pair, h.repairs_head_sha,
         a.attempt_no, a.state, a.outcome, a.failed_head, a.choice->>'line' as line
  from change_records c
  join change_hand_ins h on h.change_id = c.id and h.disposition = 'bound'
  left join change_attempts a on a.change_id = c.id
    and h.generation between a.first_generation and a.last_generation
  where c.company_id = $1 and c.epoch_id = $2
)
select heads.*,
  case
    when heads.attempt_no is null then 'after_close'
    when heads.failed_head = heads.head_sha then 'closed_attempt'
    when heads.state = 'closed' then 'final'
    when heads.state = 'ending' then 'ending'
    else 'awaiting_verdict'
  end as disposition
from heads order by change_id, generation;

-- Coverage: quarantined hand-ins by reason.
select disposition, count(*) from change_hand_ins
where company_id = $1 and epoch_id = $2 and disposition <> 'bound' group by disposition;
```

Rows are kept after their epoch ends, until their company is deleted. Deleting a task
clears its live link and keeps the immutable `*_ref` copy, so a deleted task never
frees a bound head or a change for re-binding.
