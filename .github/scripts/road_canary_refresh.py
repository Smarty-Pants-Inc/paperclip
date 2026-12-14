"""Refresh only the held road-canary fixture branches via GitHub REST."""

import re
import time


_REPO = "Smarty-Pants-Inc/paperclip"
_BASE = "fix-line"
_BRANCHES = {
    "refuse": "ci-canary/named-refuse",
    "pass": "ci-canary/pass-marker",
    "advisory": "ci-canary/refuse",
}
_SHA = re.compile(r"[0-9a-f]{40}")


def _same_branch(endpoint, branch):
    repo = endpoint["repo"]
    name = repo["full_name"] if repo else None
    return isinstance(name, str) and name.lower() == _REPO.lower() and endpoint["ref"] == branch


def _eligible(pr, branch):
    return (
        pr["state"] == "open"
        and pr["draft"] is False
        and pr["merged_at"] is None
        and pr["merged"] is False
        and _same_branch(pr["base"], _BASE)
        and _same_branch(pr["head"], branch)
        and any(label["name"] == "hold" for label in pr["labels"])
    )


def _ref_sha(ref, branch):
    obj = ref["object"]
    if ref["ref"] != f"refs/heads/{branch}" or obj["type"] != "commit" or not _SHA.fullmatch(obj["sha"]):
        raise RuntimeError("unexpected branch ref")
    return obj["sha"]


def _read_ref(api, branch):
    return _ref_sha(api("GET", f"git/ref/heads/{branch}"), branch)


def _parents(commit):
    return [parent["sha"] for parent in commit["parents"]]


def _refresh_one(api, number, branch, tip, message):
    def read_pr():
        pr = api("GET", f"pulls/{number}")
        seen_number = pr["number"]
        if type(seen_number) is not int or seen_number != number or not _eligible(pr, branch):
            raise RuntimeError("pull request no longer a held fixture")
        return pr

    def verify_before_write():
        if read_pr()["head"]["sha"] != head or _read_ref(api, branch) != head:
            raise RuntimeError("fixture head changed")

    head = read_pr()["head"]["sha"]
    if head == tip:
        raise RuntimeError("fixture head equals fix-line tip")
    verify_before_write()
    # Merge into the fixture branch, never into fix-line. A PR's test merge
    # can still name an older base even when the fix-line ref is current.
    merge = api("POST", "merges", {"base": branch, "head": tip, "commit_message": message})
    if merge is None:
        # HTTP 204: the tip is already in the fixture. Advance the same tree
        # once so the road must issue a new verdict, even on a quiet day.
        verify_before_write()
        tree = api("GET", f"git/commits/{head}")["tree"]["sha"]
        created = api("POST", "git/commits", {"message": message, "tree": tree, "parents": [head]})
        new_sha = created["sha"]
        if (not _SHA.fullmatch(new_sha) or new_sha == head or
            created["tree"]["sha"] != tree or _parents(created) != [head]):
            raise RuntimeError("created fixture commit did not match request")
        verify_before_write()
        updated = api("PATCH", f"git/refs/heads/{branch}", {"sha": new_sha, "force": False})
        if _ref_sha(updated, branch) != new_sha:
            raise RuntimeError("fixture branch update response did not match")
    else:
        new_sha = merge["sha"]
        if not _SHA.fullmatch(new_sha) or new_sha in (head, tip) or _parents(merge) != [head, tip]:
            raise RuntimeError("fixture merge did not use the expected parents")
    # The PR view can lag the ref update. Wait only while it shows the old head.
    for attempt in range(5):
        if attempt:
            time.sleep(1)
        seen = read_pr()["head"]["sha"]
        if seen != head:
            break
    if seen != new_sha or _read_ref(api, branch) != new_sha:
        raise RuntimeError("fixture head readback did not match")
    # A fixture whose change has landed on fix-line leaves an empty diff, and the
    # road then skips its journeys by path scope instead of giving a verdict.
    compare = api("GET", f"compare/{tip}...{new_sha}")
    if compare["merge_base_commit"]["sha"] != tip or not compare["files"]:
        raise RuntimeError("fixture has no change left against fix-line")
    return number, new_sha


def refresh(api, run_key, fixtures, roles=tuple(_BRANCHES)):
    """Return (pinned tip or None, refreshed roles, failed roles).

    api takes repository-relative paths. The caller supplies run_key as
    '<GITHUB_RUN_ID>-<GITHUB_RUN_ATTEMPT>' from the trusted Actions context and
    fixtures as a trusted allowlist of role to (PR number, exact branch).
    """
    if not isinstance(run_key, str) or not re.fullmatch(r"[1-9][0-9]*-[1-9][0-9]*", run_key):
        return None, {}, dict.fromkeys(roles, "invalid GitHub run key")
    try:
        tip = _read_ref(api, _BASE)
    except RuntimeError as exc:
        return None, {}, dict.fromkeys(roles, str(exc))
    except (KeyError, TypeError):
        return None, {}, dict.fromkeys(roles, "invalid fix-line ref response")

    run_id, attempt = run_key.split("-")
    refreshed, failures = {}, {}
    for role in roles:
        branch = _BRANCHES[role]
        target = fixtures.get(role)
        if target is None:
            failures[role] = "fixture not configured"
            continue
        if (
            not isinstance(target, tuple)
            or len(target) != 2
            or type(target[0]) is not int
            or target[0] <= 0
            or target[1] != branch
        ):
            failures[role] = "invalid fixture allowlist entry"
            continue
        # Different old parents keep the heads distinct; also distinguish the
        # commits by role in case two local fixture branches ever converge.
        message = f"Refresh road canary (GitHub run {run_id}, attempt {attempt}): {role}"
        try:
            refreshed[role] = _refresh_one(api, target[0], branch, tip, message)
        except RuntimeError as exc:
            failures[role] = str(exc)
        except (KeyError, TypeError):
            failures[role] = "unexpected GitHub response"
    return tip, refreshed, failures
