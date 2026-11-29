# Operator warm-session close

`POST /api/instance/warm-sessions/close` is an instance-admin-only, process-local
operator door. It uses the same `assertInstanceAdmin` authorization as the
instance database-backup route (including local implicit board access).

```json
{"environmentId":"<environment UUID>","providerLeaseId":"<exact provider lease ID>"}
```

Both fields are required. Extra fields, including force flags, are rejected.
The door calls `closeWarmNativeSessionsForEnvironment` with that exact pair,
`forceStopUnsettled: false`, and reason `operator put-away before restart`.
Active/preparing owners are reported as busy, without a close-on-release fence.
A refused unsettled close cannot use the helper's forced retained-Runner stop
fallback when explicit false was supplied. Other callers retain their existing
unspecified/true behavior.

The response includes the unchanged `WarmNativeSessionCloseResult` fields
(`closed`, `busy`, `failed`, `failures`), an `outcome` of `closed`, `busy`,
`failed`, or `not_warm_here`, and `lease`: the newest matching lease row's
`id`, `status`, and validated `hasStopAndRetainReceipt`, or null. Busy/failed
are operation results, not permission to force retirement. No warm owner in
this process produces `not_warm_here`, even if a lease row exists elsewhere.

**Do not equate `closed` with a stopped sandbox or a verified new backup.**
The existing helper closes/forgets the warm owner; it does not itself dispatch
and await sandbox stop-only settlement. It can also forget an owner proven
already gone. The returned receipt/status deliberately expose that distinction.
The next successful compatible run follows the existing reusable-lease resume
and suspended-checkpoint road; this endpoint introduces no new resume policy.

Each valid authenticated attempt records one `instance.warm_session.close`
activity, including forbidden attempts: actor, environment, provider lease ID,
outcome and counts only, never failure text or conversation content. A known
lease uses its owning company. An unknown target uses the first company by
UUID because activity rows require a company; an empty instance fails closed
before any close because it cannot record that audit. Malformed and
unauthenticated requests fail before target audit.

This endpoint is not a shutdown sweep, does not enumerate remote owners, and
never acquires, replaces or destroys a box. A controller restart should not be
represented as safe merely because the response says `closed`.
