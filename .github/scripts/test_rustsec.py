import unittest

from rustsec import CHECKSUM, applicable


class RustSecTests(unittest.TestCase):
    package = {
        "name": "curve25519-dalek",
        "version": "4.1.3",
        "source": "registry+https://github.com/rust-lang/crates.io-index",
        "checksum": CHECKSUM,
    }
    stable = "rustc\nrelease: 1.100.1\n"

    def test_reviewed_package_on_stable(self):
        self.assertTrue(applicable([self.package], self.stable, None))

    def test_other_compilers_and_bootstrap(self):
        for version in ["1.100.1-nightly", "1.100.1-beta.1", "unknown"]:
            with self.subTest(version=version):
                self.assertFalse(applicable([self.package], f"release: {version}", None))
        self.assertFalse(applicable([self.package], self.stable, "1"))

    def test_unreviewed_dependency_graph(self):
        for change in [{"version": "4.2.0"}, {"version": "5.0.0"}, {"source": "git"}, {"checksum": ""}]:
            with self.subTest(change=change):
                self.assertFalse(applicable([{**self.package, **change}], self.stable, None))
        self.assertFalse(applicable([self.package, self.package], self.stable, None))
        self.assertFalse(applicable([], self.stable, None))
