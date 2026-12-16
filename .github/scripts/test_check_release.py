import json
import subprocess
import unittest
from unittest.mock import patch

from check_release import CRATE, check_tag, needs_publish, wait_for_index


class ReleaseTests(unittest.TestCase):
    package = {"name": CRATE, "version": "1.2.3"}
    index = json.dumps({"name": CRATE, "vers": "1.2.3", "yanked": False})

    def test_new_version(self):
        self.assertTrue(needs_publish("1.2.4", self.index))

    def test_duplicate_event(self):
        self.assertFalse(needs_publish("1.2.3", self.index))

    @patch("check_release.time.sleep")
    @patch("check_release.subprocess.check_output")
    def test_waits_for_registry_propagation(self, read, sleep):
        read.side_effect = [self.index.replace("1.2.3", "1.2.2"), self.index]
        wait_for_index("1.2.3")
        sleep.assert_called_once_with(5)

    @patch("check_release.time.monotonic", side_effect=[0, 180])
    @patch("check_release.missing_from_index", return_value=True)
    def test_missing_upload_is_not_a_success(self, *_):
        with self.assertRaises(TimeoutError):
            wait_for_index("1.2.4")

    def test_yanked_version(self):
        yanked = json.dumps({"name": CRATE, "vers": "1.2.4", "yanked": True})
        with self.assertRaisesRegex(ValueError, "yanked"):
            needs_publish("1.2.4", self.index + "\n" + yanked)

    def test_invalid_index(self):
        for response in ("", "invalid", self.index.replace(CRATE, "other")):
            with self.subTest(response=response), self.assertRaises(ValueError):
                needs_publish("1.2.4", response)

    def test_wrong_tag_or_package(self):
        with self.assertRaises(ValueError):
            check_tag(self.package, "v1.2.4")
        with self.assertRaises(ValueError):
            check_tag({**self.package, "name": "other"}, "v1.2.3")

    @patch("check_release.subprocess.check_output", side_effect=["past", "current"])
    def test_moved_tag(self, _):
        with self.assertRaisesRegex(ValueError, "event commit"):
            check_tag(self.package, "v1.2.3")

    @patch("check_release.subprocess.check_output", return_value="current")
    @patch("check_release.subprocess.run")
    def test_requires_main_history(self, run, _):
        run.side_effect = subprocess.CalledProcessError(1, "git merge-base")
        with self.assertRaises(subprocess.CalledProcessError):
            check_tag(self.package, "v1.2.3")
        run.assert_called_once_with(
            ["git", "merge-base", "--is-ancestor", "current", "refs/remotes/origin/main"],
            check=True,
        )
