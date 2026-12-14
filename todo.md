# Production Store integration checklist

Production database adapters belong to the application.
[`persist.FuncStore`](persist/example_test.go) shows the transaction boundary.
The [SQLite suite](integration/sqlite) already exercises state and outbox
commit, rollback, concurrent writers, revision mismatches, command IDs,
skipped inserts and an injected response failure after commit.

For each production database and driver, the application still needs to verify
the following with its own schema and isolation settings.

- [ ] Run [`persist/persisttest`](persist/persisttest) against the adapter.
      Join the single callback before returning from Update, including on
      cancellation. Disable retries that can rerun effects.
- [ ] Exercise competing writers. A stale revision must roll back state and
      outbox together and return an error matching `persist.ErrConflict`.
- [ ] Enforce unique command IDs. Check the affected row count, reject
      mismatched order, event or payload, and test the application's policy
      for an identical retry.
- [ ] Test errors, panics and cancellation before commit. Inject a lost
      connection during commit and reconcile an unknown outcome by loading
      the aggregate and command before retrying.
- [ ] Verify idempotent outbox relays and consumers under duplicate delivery.
      Keep external calls outside the transaction's rollback assumptions.
