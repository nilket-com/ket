# Rust toolchain and dependency updates

The repository pins Rust 1.100.1, including Cargo, Clippy and rustfmt, in the
root `rust-toolchain.toml`. Rustup finds this file from both the root workspace
and the separate `nilket/` workspace. Keep Rust 1.98.1 installed for historical
receipts and compiler comparisons. Installing the named toolchains does not
require changing the host's default:

```sh
rustup toolchain install 1.100.1 --profile minimal --component clippy,rustfmt
```

The root `.cargo/config.toml` sets a seven-day minimum publication age and
explicitly denies newer versions during dependency resolution. Cargo reads
ancestor configuration from both workspace directories. Versions already in
the lockfile remain usable; this is a policy for resolving updates, not a
retroactive ban on the committed dependency graph. Registries without publish
timestamps cannot enforce this policy. Both committed lockfiles stay unchanged
in the toolchain migration.

For an urgent, reviewed update, make a one-command exception for the exact
package and version. Do not remove or weaken the committed configuration:

```sh
cargo --config 'registry.global-min-publish-age="0"' update -p PACKAGE --precise VERSION
```

Run that command from the intended workspace. Review the resulting lockfile,
including transitive changes, before committing it. Subsequent commands resume
the seven-day policy. A registry-specific minimum-age configuration or an
environment override can also change the effective policy; qualification runs
must record or clear such overrides.

References: [Cargo configuration](https://doc.rust-lang.org/cargo/reference/config.html#registryglobal-min-publish-age),
[publication-age resolver policy](https://doc.rust-lang.org/cargo/reference/config.html#resolverincompatible-publish-age),
and [registry publication timestamps](https://doc.rust-lang.org/cargo/reference/registry-index.html).

The Cargo 1.100.1 binary reports commit `3acc79c0c`; its [matching Cargo
reference source](https://raw.githubusercontent.com/rust-lang/cargo/3acc79c0c/doc/book/src/reference/config.md)
contains these configuration keys and their supported values. The resolver
control runs the installed 1.100.1 binary itself.
