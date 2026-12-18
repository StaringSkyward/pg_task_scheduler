# Publishing: Decisions and Release Steps

This records the decisions made when preparing `pg_task_scheduler` for
crates.io, and what each one should look like from outside. The admin crate,
`pg_task_scheduler_admin`, is held back for now (§2). The record ends with the
release steps.

Each entry has a source: **(user)** means the user decided it; **(call)** means
it was a judgement call made during the work, open to change.

## Decisions

### 1. The example app stays off crates.io

- **Source:** user.
- **Decision:** `example-app/` is a separate package with `publish = false`. It
  is excluded from the workspace, and neither published crate contains it. It
  stays in the repository and is kept in step with the core crate. The README
  links to it on GitHub. A future GitHub Pages site for the project will say
  more about it.
- **Why:** It is a demo, not a library.
- **Expected behaviour:** `cargo package --list` for either crate shows no
  `example-app` files, and `cargo publish` refuses `example-app`.

### 2. The admin crate is not published yet

- **Source:** user.
- **Decision:** `pg_task_scheduler_admin` has `publish = false`. It stays in the
  workspace and is maintained with the core crate, and is available from
  GitHub. Its crates.io metadata, `include` list and docs.rs settings stay, so
  publishing it later needs only that line removed.
- **Why:** Whether it is worth publishing waits on feedback from users about
  its value and features. A published version cannot be deleted, only yanked,
  and it would make the crate's API a semver commitment.
- **Expected behaviour:**
  - The admin README and the core guide's [Admin UI](guide/Operations.md#admin-ui)
    section say the crate is on GitHub but not published, pending user feedback,
    and invite that feedback in GitHub issues.
  - Embedding it means taking both crates from the same git tag. That resolves
    to one copy of the core crate; this was checked with `cargo tree` against a
    local git URL. Taking the core crate from crates.io and the admin crate from
    git builds two copies of the core crate.
  - The standalone server installs with
    `cargo install --locked --git https://github.com/StaringSkyward/pg_task_scheduler --tag v0.1.1 pg_task_scheduler_admin`.
  - `cargo publish -p pg_task_scheduler_admin` refuses to run.

### 3. Packages contain only what a user builds or reads

- **Source:** call.
- **Decision:** Each crate has an `include` list:
  - core: `src`, `migrations`, `docs/guide`, `README.md` and `LICENSE`;
  - admin, ready for when it is published: `src`, `assets`, `templates`,
    `README.md` and `LICENSE`. The admin crate's `LICENSE` is a symlink to the
    root one.

  Tests, the rest of `docs/`, CI config, compose files, the justfiles and
  `rust-toolchain.toml` stay in the repository.
- **Why:** The integration tests need a database, and the rest is tooling for
  this repository.
- **Expected behaviour:** `cargo package --list` shows only those paths, plus
  the files Cargo generates.

### 4. README links are absolute GitHub URLs

- **Source:** call.
- **Decision:** Links from either README to other files in the repository use
  `https://github.com/StaringSkyward/pg_task_scheduler/blob/main/...`. The
  guide's pages are not a crate front page, so they use relative links, except that
  the migrations link points at the release tag (`tree/v0.1.1/migrations`).
- **Why:** Each README is also its crate's front page on docs.rs, through
  `#![doc = include_str!("../README.md")]`. docs.rs cannot resolve relative
  links to files outside the crate.
- **Expected behaviour:** The links work on GitHub, crates.io and docs.rs, but
  only once the repository is public. Links into `docs/` show the latest `main`,
  not the published version. The migrations link 404s until the tag is pushed.

### 5. docs.rs builds every feature, with feature badges

- **Source:** call.
- **Decision:** Both crates set `[package.metadata.docs.rs] all-features = true`
  (the admin crate's takes effect once it is published). The core crate has
  `#![cfg_attr(docsrs, feature(doc_cfg))]`.
- **Why:** docs.rs builds only default features otherwise, and everything behind
  `cron` (`jobs`, `CronExpression`, `CreateJob`, ...) would be missing.
- **Expected behaviour:** docs.rs shows the `cron` items, each marked as needing
  that feature.

### 6. Every public item is documented

- **Source:** user.
- **Decision:** Both crates have `#![warn(missing_docs)]`. CI runs clippy with
  `-D warnings`, so an undocumented public item fails a PR.
- **Expected behaviour:** `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps
  --all-features` passes for both crates.

### 7. The admin crate's dependencies are not exact-pinned

- **Source:** call.
- **Decision:** The `=x.y.z` requirements (argon2, askama, base64,
  serde_urlencoded, toml, tracing-subscriber) became ordinary caret requirements
  at the same versions.
- **Why:** An application that embeds the admin router resolves one version of
  each crate for its whole dependency tree. This is true whether the admin crate
  comes from git or from crates.io. An exact pin in a library forces that
  version on the application, so resolution fails if any other dependency
  needs a newer patch release.
- **Expected behaviour:** `Cargo.lock` is unchanged, so this repository builds
  the same. `cargo install --locked --git ...` uses the repository's
  lockfile.

### 8. `CancellationToken` is re-exported

- **Source:** call.
- **Decision:** `pg_task_scheduler::CancellationToken` re-exports
  `tokio_util::sync::CancellationToken`.
- **Why:** `Scheduler::run_until_shutdown` takes one, and
  `TaskContext::cancellation` is one, so every user needs the type.
- **Expected behaviour:** A worker needs no direct `tokio-util` dependency.

### 9. `runtime::Registry` and `runtime::Handler` are private

- **Source:** call.
- **Decision:** They are no longer exported.
- **Why:** No public API accepts or returns them. Handlers are registered through
  `SchedulerBuilder::register` and `register_task`.
- **Expected behaviour:** No change for any user of the builder.

### 10. Minimum Rust version is 1.88

- **Source:** call.
- **Decision:** `rust-version = "1.88"`, set once in `[workspace.package]`.
- **Why:** The crates use let chains, which became stable in 1.88. The
  dependencies need at most 1.86 (Diesel). The workspace was checked with 1.88,
  and failed to build with 1.87.
- **Expected behaviour:** Cargo reports a clear error on an older toolchain.
  CI's `msrv` job runs `cargo +1.88 check --workspace --all-features --locked`,
  so a newer language feature in either crate, or a locked dependency that
  needs a newer Rust, fails CI. That job only checks: it runs no tests or
  clippy on 1.88, and does not cover the example app. CI's other cargo builds,
  clippy runs and tests use the toolchain pinned in `rust-toolchain.toml`
  (1.100.0), against PostgreSQL 14 and 18; only the format check uses nightly.
- **Changed by review 02:** no CI job ran on 1.88
  ([Review decisions, entry 32](ReviewDecisions.md#32-ci-checks-the-minimum-rust-and-postgresql-18)).

### 11. First release is plain `0.1.0`

- **Source:** call.
- **Decision:** Plain `0.1.0`, with no pre-release suffix. The README says the crate is
  in beta, and says what that rests on: what was tested, what was not, that external
  effects are not exactly-once, and that the admin crate is separate.
- **Why:** Under Cargo's semver rules a new 0.x minor version may break the API,
  so `0.1.0` already promises little, and `cargo add` skips pre-release versions
  by default. Patch releases are different; see §13.
- **Changed by the beta review:** the README said "early alpha" until the tests
  repeated, the outbox sizing was corrected and recovery was demonstrated
  ([Review decisions, entries 149, 150 and 153](ReviewDecisions.md#beta-review-2026-12-16-findings)).

### 12. The README describes the first release, not its history

- **Source:** call.
- **Decision:** These notes came out of the READMEs, because no published
  version has ever lacked `0003`:
  - how to upgrade to `0003`;
  - behaviour of workers from before `0003`;
  - the replay audit table that `0003` used to replace;
  - the core crate's former `axum` feature.

  Later, review 01 edited `0001`–`0003` in place, so the first release has no
  schema history at all
  ([Review decisions, entry 17](ReviewDecisions.md#17-the-migrations-were-edited-in-place)).
- **Expected behaviour:** The old upgrade notes survive only as history, in git
  and in section 9 of [Admin UI decisions](AdminUI.md#9-upgrade), which is
  marked superseded. A database built by an unreleased version must be dropped
  and recreated; there is no upgrade path from it.

### 13. Patch releases are compatible; published migrations are frozen

- **Source:** call.
- **Decision:**
  - The README tells users to depend on `"0.1"`, and Cargo treats every `0.1.x`
    as a compatible update of that. So a `0.1.x` release must compile against
    existing code and run on the schema that `0.1.0` created.
  - Everything else waits for `0.2.0` or later: a changed or removed public item,
    a schema change the crate needs, a new major version of Diesel or
    diesel-async, a higher minimum Rust or PostgreSQL version, or a change to
    documented behaviour. `#[doc(hidden)]` items are outside the promise.
  - Once `0.1.0` is published, `0001`–`0003` are never edited again. Each later
    schema change is a new numbered migration. A patch release can ship one only
    if the crate also works without it, such as an index.
  - A release with upgrade steps adds them to [Upgrading](guide/Upgrading.md), which is
    packaged with the crate.
- **Why:** `cargo update` installs a patch release without asking. A patch that
  broke the build, or needed a migration nobody had applied, would break a
  working deployment.
- **Expected behaviour:** an application on `"0.1"` can run `cargo update` and
  redeploy without touching its code or its database. An existing installation
  upgrades by applying the migrations after its last one, then deploying.
  Editing migrations in place, as reviews 01 to 2026-11-30 did, ends with this
  release.

### 14. The README is short, and the guide is in `docs/guide/`

- **Source:** user, for what the README keeps and for moving the rest into files of their
  own; call, for the rest of this entry.
- **Decision:**
  - Users said the README was too big. It keeps the introduction, Install, Feature Flags
    and Guarantees, then links to one page per former section.
  - The pages have a directory of their own, apart from the design and decision records in
    `docs/`, and are packaged with the crate. `docs/Tests.md` is not one of them: it is
    about running tests that the package does not contain.
  - The text moved as it was. Only headings, links, version numbers and phrases such as
    "this section" changed.
- **Trade-off:** the crate's front page on crates.io and docs.rs no longer has a code
  sample, and links to the guide on `main` (§4). The guide for an exact version is in its
  package and at its tag.
- **Expected behaviour:** the checks followed the text. The guide's Rust samples are still
  doctests, `tests/role_grants.rs` runs the SQL in `DatabaseRoles.md` and `Worker.md`, and
  CI's consumer builds from the README's Install block and the guide's samples. A build
  does not need `docs/`.

## Release steps

Work from a clean checkout of the release commit. Steps 1 to 3
change nothing outside it. Steps 4 and 5 are public, and a published version
can be yanked but not replaced.

1. Package the core crate into an empty directory and check the archive:

   ```sh
   rm -rf target/package
   cargo +1.88 package -p pg_task_scheduler --locked
   tar -tzf target/package/pg_task_scheduler-0.1.1.crate
   tar -xzOf target/package/pg_task_scheduler-0.1.1.crate \
     pg_task_scheduler-0.1.1/Cargo.lock | cargo audit --file -
   sha256sum target/package/pg_task_scheduler-0.1.1.crate
   ```

   The list must hold `src`, `migrations`, `docs/guide`, `README.md` and `LICENSE` (§3). Record
   the commit and the checksum.
2. Run `.github/consumer/run.sh` against each supported PostgreSQL version. It
   refuses a checkout with uncommitted files, and an archive whose version or
   recorded commit is not the one checked out. It then builds a lockfile-free
   consumer from the unpacked archive on Rust 1.88, using exactly the README's
   Install dependencies and the guide's verbatim samples, and runs its task to `done`. Also
   require CI's `consumer` (PostgreSQL 14 and 18), `audit`, `msrv` and `test`
   jobs to pass on the release commit.
3. Run `cargo +1.88 publish --dry-run --locked -p pg_task_scheduler`, then take the
   checksum again. It must be step 1's: the dry run rebuilds the archive, and another
   Cargo version writes the same files with different tar headers.
4. Tag the release and push the tag: `git tag v0.1.1 && git push origin v0.1.1`.
   The migrations link in `docs/guide/DatabaseSchema.md`, and the git instructions for the
   admin crate in `docs/guide/Operations.md` and `admin/README.md`, point at it. Open that
   migrations link before going on: the packaged guide cannot be corrected without a new
   release.
5. Publish it: `cargo +1.88 publish --locked -p pg_task_scheduler`. Then add the
   published version to a fresh project from crates.io and run the guide's
   Enqueue and Worker samples once.
6. For the next release, first decide patch or minor by §13, then bump:
   - both crates' `version`;
   - the admin crate's `pg_task_scheduler` dependency version;
   - every tag (such as `v0.1.1`) in `docs/guide/`, `admin/README.md` and this file.

To publish the admin crate later:
1. Remove `publish = false` from `admin/Cargo.toml`.
2. Switch the git instructions in `docs/guide/Operations.md` and `admin/README.md` to
   crates.io ones.
3. Publish it after the core crate.
