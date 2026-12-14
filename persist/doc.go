// Package persist applies a flat statemachine Machine through an adapter-owned
// unit of work.
//
// A Store is deliberately stronger than a getter and setter. Its Update method
// loads one aggregate state, invokes a transition callback exactly once, and
// conditionally commits the returned state in the same unit of work. An SQL
// adapter can pass its transaction to the callback, allowing the transition's
// effect to update the aggregate and append an outbox record atomically with
// the state change. Only work performed through that unit is atomic; a network
// call made by an effect cannot be rolled back by the Store.
//
// A Store must wait for the callback to finish and must never retry it.
// Fire and Step report [ErrStoreContract] for a repeated or incomplete step,
// including a swallowed panic or runtime.Goexit. They also reject success
// without a callback, after a failed callback, or with a different state.
// A retained callback cannot start work after the update closes. Work
// already admitted can outlive a broken Store. These checks cannot verify
// that an adapter actually persisted its reported result.
//
// Effects can escape before a version conflict, cancellation, or commit
// failure is discovered. The application decides whether to retry. Callers
// should reload first and use a stable idempotency key. An outbox should
// enforce that key uniquely so a repeated command cannot enqueue two outbox
// records. Relays and consumers still need idempotency because broker delivery
// is commonly at least once.
//
// Context cancellation does not prove that a commit did not happen: it can
// race the storage engine's commit point. Treat an ambiguous cancellation or
// commit error as an unknown outcome and reload before retrying.
//
// The package supplies two adapters: [MemoryStore] for local execution and
// tests, and [FuncStore] for binding an application transaction implementation.
// [Fire] reports the Store's state result. [Step] additionally exposes whether
// the transition callback ran, the loaded From, the state To returned by the
// transition, and whether the Store confirmed success. To equals From on
// refusal or effect failure. A later Store error can leave To at the selected
// destination even though the durable outcome is unknown.
//
// Production database adapters remain application-owned. The persist/persisttest
// package supplies reusable contract checks; applications should also test
// isolation, conditional writes, effect rollback, and outbox atomicity against
// their actual database. The repository's separate integration/sqlite module
// demonstrates those checks against SQLite without adding dependencies to
// this library.
package persist
