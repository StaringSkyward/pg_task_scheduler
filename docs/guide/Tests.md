# Tests

```sh
cp .env.example .env
docker compose up -d db
cargo test --workspace --all-features
```

Every integration test installs the schema into an isolated PostgreSQL schema.
