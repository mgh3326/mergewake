package pipeline

// A long run is a struct whose methods are its steps: the struct holds what the
// steps share, and a step that ends the run returns how it ended. A nil end
// goes on to the next step.

// exitHooks are the clean-ups the steps of one run arrange for its end.
type exitHooks []func()

func (h *exitHooks) onExit(f func()) { *h = append(*h, f) }

// exit runs the hooks last to first, each one even if a later one panics, as
// the deferred calls of one function run.
func (h *exitHooks) exit() {
	for _, f := range *h {
		defer f()
	}
}

// passEnd is how a step ended a reviewer pass.
type passEnd struct {
	out passOutcome
	err error
}

func endPass(out passOutcome, err error) *passEnd { return &passEnd{out, err} }

// stepEnd is how a step ended a run that returns only an error.
type stepEnd struct{ err error }

func endStep(err error) *stepEnd { return &stepEnd{err} }
