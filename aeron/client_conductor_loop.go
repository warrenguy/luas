package aeron

import (
	"errors"

	"github.com/warrenguy/luas/idlestrategy"
)

// newConductorIdleStrategy builds the conductor strategy for one client. It
// returns nil in invoker mode.
func newConductorIdleStrategy(cfg Config) (idlestrategy.IdleStrategy, error) {
	switch {
	case cfg.UseConductorInvoker:
		return nil, nil
	case cfg.NewConductorIdleStrategy == nil:
		return idlestrategy.NewSleepingMillis(cfg.IdleSleepDuration), nil
	}

	strategy := cfg.NewConductorIdleStrategy()
	if strategy == nil {
		return nil, errors.New("aeron: NewConductorIdleStrategy returned nil")
	}
	return strategy, nil
}

// startConductorLoop starts the conductor goroutine on strategy. A nil
// strategy selects invoker mode and does not start the goroutine.
func (client *Client) startConductorLoop(strategy idlestrategy.IdleStrategy) {
	if strategy == nil {
		return
	}

	client.conductorLoopDone = make(chan struct{})

	go client.runConductorLoop(strategy)
}

// runConductorLoop calls DoWork and then Idle until Close or termination.
//
// The loop checks before each step, so a Close or termination inside DoWork
// still idles once. The loop does not Close the client.
func (client *Client) runConductorLoop(strategy idlestrategy.IdleStrategy) {
	for !client.closed.Load() && !client.IsTerminating() {
		client.conductorLoopStep(strategy)
	}

	close(client.conductorLoopDone)
}

func (client *Client) conductorLoopStep(strategy idlestrategy.IdleStrategy) {
	work := client.DoWork()
	strategy.Idle(work)
}
