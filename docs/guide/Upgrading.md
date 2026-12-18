# Upgrading

`pg_task_scheduler = "0.1"` accepts every `0.1.x`, so `cargo update` can move you to
a newer patch release at any time. Each change therefore ships in one of two ways:

| Release | Can contain | What you do |
| --- | --- | --- |
| Patch (`0.1.x`) | Fixes and additions that compile against your code and run on the schema you already have. It can include a migration only if the crate also works without it, such as an index. | Update. Apply any new migration when it suits you. |
| Minor (`0.2.0` or later) | Anything else: a changed or removed public item, a schema change the crate needs, a new major version of Diesel or diesel-async, a higher minimum Rust or PostgreSQL version, or a change to documented behaviour. | Change the version requirement and follow that release's upgrade steps. |

Published migrations never change. Later schema changes arrive as new numbered
directories in `migrations/`, so an existing database needs only the ones after the
last it applied. To upgrade:

1. Read this page at the new version's tag. It lists each release that has upgrade
   steps. None has any yet: 0.1.1 changes only the documentation.
2. Copy the new migration directories into your own migrations, as you did for
   `0001`.
3. Apply them, then deploy the new version, unless the release's steps give another
   order.

A database created from an unreleased commit has no upgrade path: drop it and
install `0001` onwards.
