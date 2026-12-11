"""Verify the normal road's commit statuses for the two held canary PRs."""

import re
import time
from datetime import datetime, timezone


_ROLES = ("refuse", "pass")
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
    if head.get("ref") != f"ci-canary/{role}" or base.get("ref") != "fix-line":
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


def _poll(api, role, number, sha, started_at, deadline):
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
    if role == "refuse":
        if state != "failure" or not description.startswith("no journey: "):
            raise RuntimeError("road status did not record the required no-journey refusal")
    elif state != "success" or not _PASS_DESCRIPTION.fullmatch(description):
        raise RuntimeError("road status did not record the required headed-chat success with paired journeys")

    status_id = status.get("id")
    if type(status_id) is not int or status_id <= 0:
        raise RuntimeError("road status has no valid immutable ID")
    _check_pr(api, role, number, sha, deadline)
    return status_id


def verify(api, refreshed, started_at):
    """Return ({role: status ID}, {role: safe failure}) using only API reads.

    Both roles share a 95-minute budget measured from the start of the refresh.
    """
    elapsed = max(0.0, (datetime.now(timezone.utc) - started_at).total_seconds())
    deadline = time.monotonic() + _TIMEOUT_SECONDS - elapsed
    verdicts, failures, waiting = {}, {}, {}
    for role in _ROLES:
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
                status_id = _poll(api, role, number, sha, started_at, deadline)
            except RuntimeError as exc:
                failures[role] = str(exc)
                del waiting[role]
            else:
                if status_id is not None:
                    verdicts[role] = status_id
                    del waiting[role]
        if waiting:
            delay = min(next_poll, deadline) - time.monotonic()
            if delay > 0:
                time.sleep(delay)
    # A fast refusal can finish long before the paired run. Do not pass if
    # either completed fixture lost its hold or moved while waiting for the other.
    if set(verdicts) == set(_ROLES):
        for role in _ROLES:
            number, sha = refreshed[role]
            try:
                _check_pr(api, role, number, sha, deadline)
            except RuntimeError as exc:
                failures[role] = str(exc)
                del verdicts[role]
    return verdicts, failures
