"""Apply one compiler-specific RustSec exception to the current lockfile."""

import os
from pathlib import Path
import re
import subprocess
import tomllib

# https://rustsec.org/advisories/RUSTSEC-2026-0620.html
# In 4.1.3 the affected AVX-512 backend requires nightly. Remove this exception
# when async-nats can use nkeys with a patched curve25519-dalek.
ADVISORY = "RUSTSEC-2026-0620"
CHECKSUM = "97fb8b7c4503de7d6ae7b42ab72a5a59857b4c937ec27a3d4539dba95b5ab2be"


def applicable(packages, compiler, bootstrap):
    dalek = [p for p in packages if p["name"] == "curve25519-dalek"]
    return (
        len(dalek) == 1
        and dalek[0]["version"] == "4.1.3"
        and dalek[0].get("source") == "registry+https://github.com/rust-lang/crates.io-index"
        and dalek[0].get("checksum") == CHECKSUM
        and re.search(r"^release: [0-9]+\.[0-9]+\.[0-9]+$", compiler, re.MULTILINE) is not None
        and not bootstrap
    )


def main():
    packages = tomllib.loads(Path("Cargo.lock").read_text())["package"]
    compiler = subprocess.check_output(["rustc", "-vV"], text=True)
    policy = Path("deny.toml").read_text()
    ignore = ""
    if applicable(packages, compiler, os.getenv("RUSTC_BOOTSTRAP")):
        print(f"::notice::{ADVISORY} requires nightly for curve25519-dalek 4.1.3")
        ignore = f"--ignore {ADVISORY}"
        policy = policy.replace("ignore = []", f'ignore = ["{ADVISORY}"]', 1)
        if tomllib.loads(policy)["advisories"]["ignore"] != [ADVISORY]:
            raise ValueError("Unexpected cargo-deny advisory policy")
    Path(os.environ["RUNNER_TEMP"], "ci-deny.toml").write_text(policy)
    with Path(os.environ["GITHUB_OUTPUT"]).open("a") as output:
        print(f"audit_args={ignore}", file=output)


if __name__ == "__main__":
    main()
