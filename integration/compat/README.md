# Stable consumer

This downstream Go module uses an unrelated import path so it can only import
the library's public packages. It requires the first stable version and uses
a local replacement to exercise the checkout without downloading a release.

Both modes of `scripts/check.sh` run the fixture. To run it alone from the
repository root, use `GOWORK=off go -C integration/compat test ./...`.

The tests check pure selection, effect failure, post-commit observer errors,
Store confirmation, queued follow-ups, inherited transitions and supervised
Issue, Verify and recovery from a saved preparation. Keep this consumer
compatible with 1.4.0. Add tests for newer APIs in their own packages.

## Compare with a stable tag

The normal check uses the checkout. To run the same consumer against a local
stable tag, export that tag to a temporary directory and point a temporary
module file at it. The checkout stays unchanged.

```sh
(
  set -eu
  export GOWORK=off
  tag=v1.4.0
  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT
  git archive "$tag" | tar -x -C "$tmp"
  cp integration/compat/go.mod "$tmp/consumer.mod"
  go -C integration/compat mod edit -modfile="$tmp/consumer.mod" \
    -replace="github.com/open-ships/statemachine=$tmp"
  go -C integration/compat test -modfile="$tmp/consumer.mod" -count=1 ./...
)
```

This is a sample of downstream behavior. Release review still covers the
full public API and documented contracts.
