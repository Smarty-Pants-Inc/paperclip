"""Verify the normal road's commit statuses for the three held canary PRs."""

import re
import time
from datetime import datetime, timezone


_ROLE_BRANCHES = {
    "refuse": "ci-canary/named-refuse",
    "pass": "ci-canary/pass-marker",
    "advisory": "ci-canary/refuse",
}
_REPOSITORY = "Smarty-Pants-Inc/paperclip"
_CONTEXT = "boat-real-run"
_PUBLISHER = "smarty-fleet-write[bot]"
_PUBLISHER_ID = 333979660
_FULL_SHA = re.compile(r"[0-9a-f]{40}")
# Match the publisher's literal '(s)' suffixes and require a positive pair count.
_PASS_DESCRIPTION = re.compile(
    r"Headed chat: success; [1-9][0-9]* paired journey\(s\); "
    r"[0-9]+ library failure\(s\) on base"
)
_NAMED_FAILURE_REASON = re.compile(r"[a-z0-9-]{1,48}")
_QUARANTINE_NOTICES = re.compile(r"(?:; [a-z0-9-]+: quarantined \(#[1-9][0-9]*\), not run)+\Z")
# The gate's contract: a take it could not verify is a harness error, never a verdict
# (journey-gate.sh never retries a take). A held REFUSE head can therefore end in this
# report-only success when the live TEST pilot mistypes the nonce or runs late.
_HARNESS_ERROR = "report-only: harness error (not a journey verdict)"
INCONCLUSIVE = "named journey take was a harness error (inconclusive, not a verdict)"
_NO_JOURNEY_ADVISORY = "report-only: no journey named (not a journey verdict)"
_RETIRED_ADVISORY = "report-only: no journey named (counted)"
_PAGE_SIZE = 100
_MAX_STATUS_PAGES = 10  # Bound each role's poll even if history is unexpectedly large.
_POLL_SECONDS = 60
_TIMEOUT_SECONDS = 95 * 60


def _get(api, path, deadline):
    # The caller owns the HTTP request timeout. Do not start another request
    # or accept a response once the shared polling budget has expired.
    if time.monotonic() >= deadline:
        raise RuntimeError("deadline expired before verifying a fresh road verdict")
    data = api("GET", path)
    if time.monotonic() >= deadline:
        raise RuntimeError("deadline expired before verifying a fresh road verdict")
    return data


def _latest_status(api, sha, deadline):
    for page in range(1, _MAX_STATUS_PAGES + 1):
        statuses = _get(api, f"statuses/{sha}?per_page={_PAGE_SIZE}&page={page}", deadline)
        if not isinstance(statuses, list):
            raise RuntimeError("invalid commit status history")
        # GitHub returns newest first. Never fall back to an older terminal
        # status if the newest entry in this context is pending or invalid.
        for status in statuses:
            if not isinstance(status, dict) or not isinstance(status.get("context"), str):
                raise RuntimeError("invalid commit status record")
            if status["context"] == _CONTEXT:
                return status
        if len(statuses) < _PAGE_SIZE:
            return None
    raise RuntimeError("road context not found within the commit status history page limit")


def _object(value):
    return value if isinstance(value, dict) else {}


def _check_pr(api, role, number, sha, deadline):
    pr = _object(_get(api, f"pulls/{number}", deadline))
    if (
        pr.get("state") != "open"
        or pr.get("merged") is not False
        or pr.get("merged_at") is not None
        or pr.get("draft") is not False
    ):
        raise RuntimeError("canary PR is not open, unmerged, and non-draft")

    head = _object(pr.get("head"))
    base = _object(pr.get("base"))
    if head.get("sha") != sha:
        raise RuntimeError("canary PR head changed after refresh")
    if head.get("ref") != _ROLE_BRANCHES[role] or base.get("ref") != "fix-line":
        raise RuntimeError("canary PR branches changed after refresh")
    for side in (head, base):
        name = _object(side.get("repo")).get("full_name")
        if not isinstance(name, str) or name.lower() != _REPOSITORY.lower():
            raise RuntimeError("canary PR is not same-repository")

    labels = pr.get("labels")
    if not isinstance(labels, list) or not any(
        _object(label).get("name") == "hold" for label in labels
    ):
        raise RuntimeError("canary PR is missing its hold label")


def _poll(api, role, number, sha, started_at, deadline, *, refuse_journey):
    status = _latest_status(api, sha, deadline)
    if status is None or status.get("state") == "pending":
        return None

    creator = _object(status.get("creator"))
    creator_id = creator.get("id")
    if creator.get("login") != _PUBLISHER or type(creator_id) is not int or creator_id != _PUBLISHER_ID:
        raise RuntimeError("road status was not published by the expected bot")
    created_at = status.get("created_at")
    created = None
    if isinstance(created_at, str):
        try:
            created = datetime.fromisoformat(created_at.replace("Z", "+00:00"))
        except ValueError:
            pass
    if created is None or created.tzinfo is None:
        raise RuntimeError("road status has no valid creation time")
    if created < started_at:
        raise RuntimeError("road status predates the canary refresh")

    state, description = status.get("state"), status.get("description")
    if not isinstance(description, str):
        raise RuntimeError("road status has no description")
    # The road appends whole quarantine notices after the verdict, not as part of it.
    description = _QUARANTINE_NOTICES.sub("", description)
    policy = None
    if role == "refuse":
        if state == "success" and description.startswith(_HARNESS_ERROR):
            raise RuntimeError(INCONCLUSIVE)
        marker = f"Named journey {refuse_journey} failed on head: "
        if (state != "failure" or not description.startswith(marker)
                or not _NAMED_FAILURE_REASON.fullmatch(description[len(marker):])):
            raise RuntimeError("road status did not identify the configured named journey as failed on head")
    elif role == "pass":
        if state != "success" or not _PASS_DESCRIPTION.fullmatch(description):
            raise RuntimeError("road status did not record the required headed-chat success with paired journeys")
    elif state == "success" and description == _NO_JOURNEY_ADVISORY:
        policy = "report-only"
    elif state == "success" and description == _RETIRED_ADVISORY:
        raise RuntimeError("stale advisory: retired road wording; refresh the fixture for a current verdict")
    elif state == "failure" and description.startswith("no journey: "):
        policy = "blocking"
    else:
        raise RuntimeError("road status did not record a recognized no-journey policy outcome")

    status_id = status.get("id")
    if type(status_id) is not int or status_id <= 0:
        raise RuntimeError("road status has no valid immutable ID")
    _check_pr(api, role, number, sha, deadline)
    return status_id, policy


def verify(api, refreshed, started_at, *, refuse_journey, roles=tuple(_ROLE_BRANCHES)):
    """Return ({role: status ID}, {role: safe failure}, advisory policy or None).

    All three roles share a 95-minute budget from refresh start. The verifier
    only reads the API and reports policy only for verified advisory evidence.
    """
    elapsed = max(0.0, (datetime.now(timezone.utc) - started_at).total_seconds())
    deadline = time.monotonic() + _TIMEOUT_SECONDS - elapsed
    verdicts, failures, waiting = {}, {}, {}
    policy = None
    for role in roles:
        if role == "refuse" and (
            not isinstance(refuse_journey, str) or not refuse_journey.strip()
        ):
            failures[role] = "named refusal journey is not configured"
            continue
        entry = refreshed.get(role)
        if not isinstance(entry, (list, tuple)) or len(entry) != 2:
            failures[role] = "missing refreshed canary PR and head"
            continue
        number, sha = entry
        if (
            type(number) is not int
            or number <= 0
            or not isinstance(sha, str)
            or not _FULL_SHA.fullmatch(sha)
        ):
            failures[role] = "invalid refreshed canary PR number or full head SHA"
            continue
        waiting[role] = (number, sha)

    while waiting:
        next_poll = time.monotonic() + _POLL_SECONDS
        for role, (number, sha) in list(waiting.items()):
            try:
                result = _poll(
                    api, role, number, sha, started_at, deadline, refuse_journey=refuse_journey
                )
            except RuntimeError as exc:
                failures[role] = str(exc)
                del waiting[role]
            else:
                if result is not None:
                    status_id, observed_policy = result
                    verdicts[role] = status_id
                    if role == "advisory":
                        policy = observed_policy
                    del waiting[role]
        if waiting:
            delay = min(next_poll, deadline) - time.monotonic()
            if delay > 0:
                time.sleep(delay)
    # A fixture may move, lose its hold, or get a new status while the other
    # fixtures are still running. Recheck the newest immutable status IDs last.
    if verdicts.keys() == set(roles):
        for role in roles:
            number, sha = refreshed[role]
            try:
                _check_pr(api, role, number, sha, deadline)
            except RuntimeError as exc:
                failures[role] = str(exc)
                del verdicts[role]
        for role, status_id in list(verdicts.items()):
            _, sha = refreshed[role]
            try:
                latest_id = _object(_latest_status(api, sha, deadline)).get("id")
                if type(latest_id) is not int or latest_id != status_id:
                    raise RuntimeError("road status changed after initial verification")
            except RuntimeError as exc:
                failures[role] = str(exc)
                del verdicts[role]
    if "advisory" not in verdicts:
        policy = None
    verdicts = {role: verdicts[role] for role in roles if role in verdicts}
    failures = {role: failures[role] for role in roles if role in failures}
    return verdicts, failures, policy
