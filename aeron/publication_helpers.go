package aeron

import (
	"context"
	"time"
)

// WaitUntilConnected waits until IsConnected or [Config.PollTimeout].
//
// Calls client DoWork between checks in invoker mode.
//
// Returns [ErrClientNotBound] when unbound.
func (pub *Publication) WaitUntilConnected(ctx context.Context) error {
	if pub.client == nil {
		return ErrClientNotBound
	}
	return waitUntilConnected(ctx, pub.client, pub)
}

// OfferWithRetry is [Publication.OfferWithRetryObserved] with a nil observer.
func (pub *Publication) OfferWithRetry(
	ctx context.Context,
	payload []byte,
) (OfferResult, error) {
	return pub.OfferWithRetryObserved(ctx, payload, nil)
}

// OfferWithRetryObserved offers payload until success, a terminal code, a
// stall, or [Config.PublicationOfferTimeout]. In invoker mode it calls client
// DoWork between offers.
//
// Behaviour:
//   - retries while [OfferResult.IsRetriable] holds
//   - sleeps [DefaultIdleSleepDuration] after BackPressured or NotConnected
//   - calls onRetriable after BackPressured or AdminAction, before the retry
//
// Returns:
//   - the position (>0) and nil on success
//   - [OfferStallError] when the position does not advance within
//     [OfferStallTimeout] of the effective timeout
//   - [OfferTerminalError] on a code that is not retriable
//   - [OfferTimeoutError] when the timeout passes
//   - [ErrClientNotBound] when the publication is unbound
//
// Each error passes through [PreferContextError] with ctx. Cluster ingress
// and archive control loops stop on NotConnected and use [OfferResult.IsBusy]
// instead.
func (pub *Publication) OfferWithRetryObserved(
	ctx context.Context,
	payload []byte,
	onRetriable OfferRetriableObserver,
) (OfferResult, error) {
	if pub.client == nil {
		return 0, ErrClientNotBound
	}
	return offerWithRetryObserved(ctx, pub.client, pub, payload, onRetriable)
}

// WaitUntilConnected matches [Publication.WaitUntilConnected].
func (ep *ExclusivePublication) WaitUntilConnected(ctx context.Context) error {
	if ep.client == nil {
		return ErrClientNotBound
	}
	return waitUntilConnected(ctx, ep.client, ep)
}

// OfferWithRetry is [ExclusivePublication.OfferWithRetryObserved] with a nil observer.
func (ep *ExclusivePublication) OfferWithRetry(
	ctx context.Context,
	payload []byte,
) (OfferResult, error) {
	return ep.OfferWithRetryObserved(ctx, payload, nil)
}

// OfferWithRetryObserved matches [Publication.OfferWithRetryObserved].
func (ep *ExclusivePublication) OfferWithRetryObserved(
	ctx context.Context,
	payload []byte,
	onRetriable OfferRetriableObserver,
) (OfferResult, error) {
	if ep.client == nil {
		return 0, ErrClientNotBound
	}
	return offerWithRetryObserved(ctx, ep.client, ep, payload, onRetriable)
}

func waitUntilConnected(
	ctx context.Context,
	client *Client,
	pub PublicationOfferer,
) error {
	return client.pollUntil(ctx, pub.IsConnected, func(timeout time.Duration) error {
		regID, streamID, sessionID := publicationIdentity(pub)
		return &WaitUntilConnectedTimeoutError{
			PublicationRegID: regID,
			StreamID:         streamID,
			SessionID:        sessionID,
			Timeout:          timeout,
			Position:         pub.Position(),
		}
	})
}
