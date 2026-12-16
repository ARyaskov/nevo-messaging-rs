"""Check the immutable event commit and skip versions already on crates.io."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import time
import tomllib

CRATE = "nevo-messaging"
INDEX = f"https://index.crates.io/ne/vo/{CRATE}"


def check_tag(package, tag):
    if package["name"] != CRATE or tag != f"v{package['version']}":
        raise ValueError(f"Expected {CRATE} and a tag matching v<version> in Cargo.toml")
    commit = subprocess.check_output(
        ["git", "rev-parse", "--verify", f"refs/tags/{tag}^{{commit}}"], text=True
    ).strip()
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    if commit != head:
        raise ValueError("Release tag no longer points at the event commit")
    subprocess.run(
        ["git", "merge-base", "--is-ancestor", head, "refs/remotes/origin/main"],
        check=True,
    )


def needs_publish(version, index):
    # This crate already exists. Missing or invalid index data must fail closed.
    if not index.strip():
        raise ValueError("Empty crates.io index response")
    versions = {}
    for line in index.splitlines():
        entry = json.loads(line)
        if entry["name"] != CRATE or not isinstance(entry["yanked"], bool):
            raise ValueError("Unexpected crates.io index entry")
        versions[entry["vers"]] = entry["yanked"]
    if versions.get(version):
        raise ValueError(f"{CRATE} {version} was yanked and cannot be republished")
    return version not in versions


def missing_from_index(version):
    index = subprocess.check_output(
        ["curl", "-fsS", "--retry", "3", "--max-time", "30", INDEX], text=True
    )
    return needs_publish(version, index)


def wait_for_index(version):
    deadline = time.monotonic() + 180
    while missing_from_index(version):
        if time.monotonic() >= deadline:
            raise TimeoutError(f"{CRATE} {version} is still missing from the index")
        time.sleep(5)
    print(f"Confirmed {CRATE} {version} in the crates.io index.")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--wait-for-index", action="store_true")
    args = parser.parse_args()
    with Path("Cargo.toml").open("rb") as manifest:
        package = tomllib.load(manifest)["package"]
    check_tag(package, os.environ["GITHUB_REF_NAME"])
    if args.wait_for_index:
        wait_for_index(package["version"])
        return
    publish = missing_from_index(package["version"])
    if not publish:
        print(f"{CRATE} {package['version']} is already published. Skipping upload.")
    with Path(os.environ["GITHUB_OUTPUT"]).open("a") as output:
        print(f"publish={str(publish).lower()}", file=output)


if __name__ == "__main__":
    main()
