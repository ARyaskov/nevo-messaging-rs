# Publishing nevo-messaging

## One-time setup

1. In the GitHub repository settings, create the `crates-io` environment. Restrict
   deployments to tags matching `v*`. Limit who can create, move or delete those
   tags with a repository ruleset. Add required reviewers if each upload should
   need approval.
2. In the [crate settings](https://crates.io/crates/nevo-messaging/settings),
   add a [GitHub trusted publisher](https://crates.io/docs/trusted-publishing)
   with these exact values.

   | Field | Value |
   | --- | --- |
   | Repository owner | `ARyaskov` |
   | Repository name | `nevo-messaging-rs` |
   | Workflow filename | `publish.yml` |
   | Environment | `crates-io` |

Only the upload job can request an OIDC token. The
[official authentication action](https://github.com/rust-lang/crates-io-auth-action)
exchanges it for a short-lived crates.io token. No long-lived Cargo secret is needed.

## Release procedure

1. Update the package version in `Cargo.toml` and regenerate the corresponding
   `Cargo.lock` entry. Review the diff and merge the change into `main`.
2. Run `cargo publish --locked --registry crates-io --dry-run` from a clean checkout.
3. Push the tag `v<version>` at the release commit **or** publish a GitHub Release
   with that tag. **Either event can publish the crate**, including a prerelease
   such as `v1.2.3-rc.1` when the manifest version is `1.2.3-rc.1`. A draft
   release does not trigger publication, but a separate tag push still does.
4. Monitor **Publish to crates.io** in Actions. Approve the environment if configured.
   Confirm the version on [crates.io](https://crates.io/crates/nevo-messaging).

The tag must point to the event commit and that commit must be reachable from
`origin/main`. Publication requires a successful dry run and the full CI workflow,
including RustSec checks of the locked and freshly resolved dependencies and
interoperability with both the published and current TypeScript peer.

Runs for the same tag are serialized. The registry is checked before CI and
again before authentication. Existing versions are skipped. A yanked version,
an unavailable index or a mismatched tag stops the workflow. After a transient
failure, rerun the failed jobs for the same commit. Use a new version for changes
to published code.

## RustSec policy

The CI-only exception for [RUSTSEC-2026-0620](https://rustsec.org/advisories/RUSTSEC-2026-0620.html)
applies to the single reviewed crates.io build of `curve25519-dalek 4.1.3`.
Its affected AVX-512 backend requires nightly. CI verifies the compiler release,
absence of `RUSTC_BOOTSTRAP`, package source, version and checksum for each
resolution. Any mismatch restores strict checks. The local `deny.toml` stays
strict. Remove the exception when the NATS dependency chain supports a patched
release. Nightly builds are outside this exception.
