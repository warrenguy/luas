//go:build !testhooks

package client

// recordIngressRetryDoWork is a no-op in production builds. The testhooks build
// replaces it with a recorder.
func recordIngressRetryDoWork() {}
