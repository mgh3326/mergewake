# Working on mergewake

mergewake is a Go daemon that decides whether pull requests merge. The same
input must give the same decision, in production and in a test. DESIGN.md
describes the packages and docs/config.md the behaviour.

## Checks

```sh
gofmt -l .        # must print nothing
go vet ./...
go test ./...     # run as a non-root user: two tests need a refused file access
```

`internal/conventions` enforces the rules marked *(checked)* as part of the tests.

## Rules

- **State files.** Read and write them through `fsutil`. A missing file is the
  empty state; a file that cannot be read is an error, never the empty state.
  Hold the decision and return or audit the error. *(checked: no dropped error
  from `fsutil.ReadJSON`, `fsutil.WriteJSON` or the round-rule state)*
- **Clock.** Take the time of a record or an age decision from the type's
  `now()`, never `time.Now()`. Real waits, context deadlines and elapsed-time
  measurements stay on the wall clock. *(checked: no `time.Now().UTC()` in the
  packages that carry a clock)*
- **Order.** Do not let map iteration order reach a decision, a message, a file
  or an API call: range over `slices.Sorted(maps.Keys(m))`, or break ties on the
  key. End a sort on a unique key.
- **Names.** Audit commands are the constants of
  `internal/pipeline/audit_commands.go`, and gate states are `prstatus.Ready`,
  `Blocked` and `Pending`. Other tools read the values, so never change one.
  *(checked)*
- **Function size.** At most 150 lines. Split a longer function into named steps.
  `longFuncs` in the conventions test lists the older exceptions; it only
  shrinks. *(checked)*
- **Errors.** Name a new error variable `err`. Keep `e` in a function that
  already uses it.
- **Tests.** Fix the clock with `Now`, use the fakes for GitHub, the notifier and
  the runner, and do not sleep to wait for a result.
