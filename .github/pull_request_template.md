## Task

- Task ID / Issue: <!-- e.g. BIEU-01 / #7 -->
- Target branch: `develop`

## Why

<!-- What problem does this change solve, and why is it needed for the project? -->

## What changed

<!-- Summarize the implementation. Keep this concrete. -->

## How to test

<!-- Exact commands and/or scenario used to verify the change. -->

```bash
mvn clean verify
```

Additional test steps:

<!-- e.g. docker compose up, kill worker-2, expected logs/state -->

## Acceptance criteria

<!-- Copy or summarize the relevant acceptance criteria from the GitHub Issue and mark verified items. -->

- [ ] Acceptance criterion 1 verified
- [ ] Acceptance criterion 2 verified

## Shared contract / configuration impact

- [ ] No Protobuf/gRPC contract change
- [ ] Protobuf/gRPC contract changed and team impact is explained below
- [ ] No `docker-compose.yml` / shared configuration change
- [ ] Shared configuration changed and impact is explained below

Impact notes:

<!-- Required when shared interfaces/configuration changed. -->

## Documentation

- [ ] No documentation update required
- [ ] Documentation updated

## Final checklist

- [ ] Branch was created from current `develop`
- [ ] Latest `develop` was merged into this branch before PR
- [ ] `mvn clean verify` passes locally
- [ ] Relevant tests were added/updated
- [ ] No generated `target/` files are committed
- [ ] No unrelated formatting/refactoring is included
- [ ] CI is green
- [ ] Ready for teammate review
