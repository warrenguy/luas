package idlestrategy

// NewDefaultBackoff returns a new backoff strategy. It matches the upstream
// AeronCluster.Context default.
func NewDefaultBackoff() IdleStrategy {
	park := DefaultParkPeriod
	return NewBackoff(1, 10, park, park)
}
