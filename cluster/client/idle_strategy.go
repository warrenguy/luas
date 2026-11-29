package client

import (
	"errors"

	"github.com/warrenguy/luas/idlestrategy"
)

// NewDefaultIdleStrategy returns a new strategy from
// idlestrategy.NewDefaultBackoff.
func NewDefaultIdleStrategy() idlestrategy.IdleStrategy {
	return idlestrategy.NewDefaultBackoff()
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
		return Config{}, errors.New("cluster client: NewIdleStrategy returned nil")
	}

	cfg.idleStrategy = idle
	return cfg, nil
}
