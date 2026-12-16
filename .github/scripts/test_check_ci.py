import unittest
from unittest.mock import patch

from check_ci import ci_ready, wait_for_ci


class ReleaseCITests(unittest.TestCase):
    repo = "example/project"
    sha = "a" * 40
    ci_run = dict(
        head_branch="main", event="push", head_sha=sha, path=".github/workflows/ci.yml",
        head_repository={"full_name": repo}, status="completed", conclusion="success",
        id=42, run_attempt=2, html_url="https://example.com/42",
    )
    job = dict(name="tests", head_sha=sha, conclusion="success")

    @patch("check_ci.time.sleep")
    @patch("check_ci.api")
    def test_waits_for_the_exact_push_attempt(self, api, sleep):
        api.side_effect = [
            {"workflow_runs": []},
            {"workflow_runs": [dict(self.ci_run, status="in_progress")]},
            {"workflow_runs": [self.ci_run]},
            {"total_count": 1, "jobs": [self.job]},
        ]
        wait_for_ci(self.repo, self.sha)
        self.assertEqual(sleep.call_count, 2)
        self.assertIn(f"ci.yml/runs?branch=main&event=push&head_sha={self.sha}", api.call_args_list[0].args[0])
        self.assertIn("/runs/42/attempts/2/jobs", api.call_args.args[0])

    @patch("check_ci.api")
    def test_rejects_other_runs_and_failed_checks(self, api):
        for change in [
            dict(head_branch="topic"), dict(head_sha="other"), dict(event="pull_request"),
            dict(event="workflow_dispatch"), dict(path=".github/workflows/other.yml"),
            dict(head_repository={"full_name": "fork/project"}),
            dict(conclusion="failure"), dict(conclusion="cancelled"),
        ]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                api.return_value = {"workflow_runs": [dict(self.ci_run, **change)]}
                ci_ready(self.repo, self.sha)

    @patch("check_ci.api")
    def test_rejects_missing_skipped_or_unrelated_jobs(self, api):
        for jobs in [
            dict(total_count=0, jobs=[]), dict(total_count=2, jobs=[self.job]),
            dict(total_count=1, jobs=[dict(self.job, conclusion="skipped")]),
            dict(total_count=1, jobs=[dict(self.job, head_sha="other")]),
        ]:
            with self.subTest(jobs=jobs), self.assertRaises(ValueError):
                api.side_effect = [{"workflow_runs": [self.ci_run]}, jobs]
                ci_ready(self.repo, self.sha)

    @patch("check_ci.time.monotonic", side_effect=[0, 2700])
    @patch("check_ci.api", return_value={"workflow_runs": []})
    def test_missing_ci_times_out(self, *_):
        with self.assertRaises(TimeoutError):
            wait_for_ci(self.repo, self.sha)
