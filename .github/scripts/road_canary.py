"""Glue for the scheduled road canary. Only this module handles the job token."""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sys
from urllib.error import HTTPError, URLError
from urllib.request import build_opener, HTTPRedirectHandler, Request

from road_canary_refresh import refresh
from road_canary_verdict import INCONCLUSIVE, verify

REPO = "Smarty-Pants-Inc/paperclip"
ROLES = ("refuse", "pass", "advisory")
FIXTURES = {
    "refuse": (1095, "ci-canary/named-refuse"),
    "pass": (1103, "ci-canary/pass-marker"),
    "advisory": (1040, "ci-canary/refuse"),
}
REFUSE_JOURNEY = "child-needs-person"


def selected_roles():
    # The retry jobs re-run only the REFUSE fixture; everything else runs all three.
    roles = tuple(os.environ.get("CANARY_ROLES", " ".join(ROLES)).split())
    if not roles or len(set(roles)) != len(roles) or not set(roles) <= set(ROLES):
        raise RuntimeError("CANARY_ROLES must name held fixture roles")
    return roles


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def api(method, path, body=None):
    request = Request(
        f"https://api.github.com/repos/{REPO}/{path}",
        method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={
            "Accept": "application/vnd.github+json",
            "Authorization": "Bearer " + os.environ["GH_TOKEN"],
            "Content-Type": "application/json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "road-gate-canary",
        },
    )
    try:
        with build_opener(NoRedirect()).open(request, timeout=20) as response:
            if method == "POST" and path == "merges" and response.status == 204:
                return None
            return json.load(response)
    except HTTPError as error:
        # Never include response bodies in the public workflow logs.
        raise RuntimeError(f"GitHub {method}: HTTP {error.code}") from None
    except (URLError, OSError, ValueError):
        raise RuntimeError(f"GitHub {method}: response unavailable") from None


def main(stage):
    if (
        os.environ.get("GITHUB_REPOSITORY") != REPO
        or os.environ.get("GITHUB_REF") != "refs/heads/master"
        or os.environ.get("GITHUB_EVENT_NAME") not in ("schedule", "workflow_dispatch")
    ):
        raise RuntimeError("Expected the canary workflow on the default branch")

    roles = selected_roles()
    if stage == "refresh":
        if set(FIXTURES) != set(ROLES) or not REFUSE_JOURNEY:
            raise RuntimeError("All three held fixtures and the named refusal journey must be pinned")
        started = datetime.now(timezone.utc).replace(microsecond=0)
        run_key = f'{os.environ["GITHUB_RUN_ID"]}-{os.environ["GITHUB_RUN_ATTEMPT"]}'
        tip, refreshed, failures = refresh(api, run_key, FIXTURES, roles)
        data = json.dumps({"started": started.isoformat(), "tip": tip, "heads": refreshed, "failures": failures})
        with Path(os.environ["GITHUB_OUTPUT"]).open("a") as stream:
            print(f"receipt={data}", file=stream)
        for role, reason in failures.items():
            print(f"{role.upper()}: {reason}", file=sys.stderr)
        return int(bool(failures) or set(refreshed) != set(roles))

    receipt = json.loads(os.environ["REFRESH_RECEIPT"])
    started = datetime.fromisoformat(receipt["started"])
    heads = receipt["heads"]
    verdicts, failures, policy = verify(api, heads, started, refuse_journey=REFUSE_JOURNEY, roles=roles)
    failures = failures | receipt["failures"]
    # The gate never retries a take, so one REFUSE harness error (a mistyped TEST
    # nonce, a slow pilot) is inconclusive: re-run only that fixture once on a new
    # head. Any other miss, or a second harness error, still fails the canary.
    retry = (os.environ.get("CANARY_RETRY_INCONCLUSIVE") == "true" and roles == ROLES
             and failures.get("refuse") == INCONCLUSIVE
             and set(failures) == {"refuse"} and set(verdicts) == {"pass", "advisory"})
    lines = ["### Road gate canary", "", f"fix-line tip: `{receipt['tip']}`",
             f"Journey policy observed on the advisory fixture: `{policy or 'unverified'}`", ""]
    expected = {
        "refuse": f"blocked because `{REFUSE_JOURNEY}` failed on head",
        "pass": "passed paired journeys",
        "advisory": "reported no journey without blocking" if policy == "report-only" else "blocked for no journey",
    }
    for role in roles:
        identity = ""
        if role in heads:
            number, head = heads[role]
            identity = f" [#{number}](https://github.com/{REPO}/pull/{number}) at " \
                       f"[`{head}`](https://github.com/{REPO}/commit/{head}) —"
        if role in verdicts and role not in failures:
            result = f"{expected[role]} (status `{verdicts[role]}`)"
        elif retry and role == "refuse":
            result = f"INCONCLUSIVE: {failures[role]}; retrying once on a fresh head"
        else:
            result = f"MISS: {failures.get(role, 'no verified verdict')}"
        lines.append(f"- **{role.upper()}:**{identity} {result}")
    summary = "\n".join(lines)
    with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a") as stream:
        print(summary, file=stream)
    print(summary)
    # Annotations show on the run page and in `gh run view` without the full log.
    if retry:
        with Path(os.environ["GITHUB_OUTPUT"]).open("a") as stream:
            print("retry=refuse", file=stream)
        print(f"::warning title=Road gate canary refuse::{failures['refuse']}; retrying once")
        return 0
    for role in roles:
        if role not in verdicts or role in failures:
            print(f"::error title=Road gate canary {role}::{failures.get(role, 'no verified verdict')}")
    return int(bool(failures) or set(verdicts) != set(roles))


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1]))
    except RuntimeError as error:
        sys.exit(str(error))
