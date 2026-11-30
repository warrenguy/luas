package archive

import (
	"errors"
	"time"

	"github.com/warrenguy/luas/idlestrategy"
)

// NewDefaultIdleStrategy returns a new backoff idle strategy. It matches the
// upstream AeronArchive.Context default.
func NewDefaultIdleStrategy() idlestrategy.IdleStrategy {
	return idlestrategy.NewBackoff(10, 20, time.Microsecond, time.Millisecond)
}

// bindIdleStrategy stores a new session strategy in cfg. It replaces any
// strategy that cfg holds.
func (cfg Config) bindIdleStrategy() (Config, error) {
	if cfg.NewIdleStrategy == nil {
		cfg.idleStrategy = NewDefaultIdleStrategy()
		return cfg, nil
	}

	idle := cfg.NewIdleStrategy()
	if idle == nil {
		return Config{}, errors.New("archive: NewIdleStrategy returned nil")
	}

	cfg.idleStrategy = idle
	return cfg, nil
}

// withIdleStrategy returns cfg with idle as the session strategy. Nil idle
// uses NewDefaultIdleStrategy.
func (cfg Config) withIdleStrategy(idle idlestrategy.IdleStrategy) Config {
	if idle == nil {
		idle = NewDefaultIdleStrategy()
	}

	cfg.idleStrategy = idle
	return cfg
}

// sessionIdleStrategy returns the session strategy. A cfg without a session
// gets a new default. Only in-package callers pass such a cfg.
func (cfg Config) sessionIdleStrategy() idlestrategy.IdleStrategy {
	if cfg.idleStrategy != nil {
		return cfg.idleStrategy
	}
	return NewDefaultIdleStrategy()
}

// newIdleStrategyOrDefault returns a new strategy from NewIdleStrategy. It
// returns a new default when NewIdleStrategy is nil or returns nil.
func (cfg Config) newIdleStrategyOrDefault() idlestrategy.IdleStrategy {
	if cfg.NewIdleStrategy != nil {
		if idle := cfg.NewIdleStrategy(); idle != nil {
			return idle
		}
	}
	return NewDefaultIdleStrategy()
}
