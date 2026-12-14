# Publish a Statechart destination after entry succeeds

A Statechart Instance keeps Source as its last committed state while exit, transition effect, and entry actions run. Destination is published only after every entry action succeeds. Entry failure, panic, or runtime.Goexit therefore leaves Source committed and emits no successful-looking Observation batch.

ActionError identifies the failing phase, state, action index, and number of completed lifecycle actions. It does not claim rollback: external effects from completed exit or entry actions may remain. Hazardous actuation still belongs in supervised execution behind independent protection.

Compilation links each handler to the nearest enclosing handler for its
event and resolves static Initial destinations. Fire, Permitted and Arrows
traverse the same candidates without caching every possible state and event
combination. Permitted still evaluates Guards eagerly in event order. Arrows
remains lazy and never runs Guards. An unconditional candidate hides higher
handlers for that event. These choices leave the entry commit point unchanged.
