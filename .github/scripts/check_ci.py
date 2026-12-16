"""Require successful push CI for the exact release commit on main."""

import json
import os
import subprocess
import time


def api(path):
    return json.loads(subprocess.check_output(["gh", "api", path], timeout=30))


def ci_ready(repo, sha):
    base = f"repos/{repo}/actions"
    data = api(f"{base}/workflows/ci.yml/runs?branch=main&event=push&head_sha={sha}&per_page=1")
    runs = data["workflow_runs"]
    if not runs:
        return False
    run = runs[0]
    if (
        run["head_sha"] != sha
        or run["head_branch"] != "main"
        or run["event"] != "push"
        or run["path"] != ".github/workflows/ci.yml"
        or run["head_repository"]["full_name"] != repo
    ):
        raise ValueError("Unexpected CI run identity")
    if run["status"] != "completed":
        return False
    if run["conclusion"] != "success":
        raise ValueError(f"CI did not pass: {run['html_url']}")

    # A successful workflow can include skipped jobs. Require a complete attempt.
    jobs = api(f"{base}/runs/{run['id']}/attempts/{run['run_attempt']}/jobs?per_page=100")
    if not jobs["jobs"] or len(jobs["jobs"]) != jobs["total_count"]:
        raise ValueError("Incomplete CI job list")
    for job in jobs["jobs"]:
        if job["conclusion"] != "success" or job["head_sha"] != sha:
            raise ValueError(f"CI job did not pass for {sha}: {job['name']}")
    print(f"Verified {jobs['total_count']} jobs for {sha}: {run['html_url']}")
    return True


def wait_for_ci(repo, sha):
    deadline = time.monotonic() + 45 * 60
    while not ci_ready(repo, sha):
        if time.monotonic() >= deadline:
            raise TimeoutError(f"No completed main push CI for {sha}")
        print(f"Waiting for main push CI for {sha}", flush=True)
        time.sleep(20)


if __name__ == "__main__":
    wait_for_ci(os.environ["GITHUB_REPOSITORY"], os.environ["GITHUB_SHA"])
