//go:build testhooks

package client

import (
	"context"
	"testing"

	"github.com/warrenguy/luas/aeron"
	"github.com/warrenguy/luas/aeron/conductor"
	"github.com/warrenguy/luas/internal/testhook"
)

func (ac *AsyncConnect) pollAddEgressSubscription(
	registrationID int64,
) (*aeron.Subscription, bool, error) {
	hooks := asyncConnectEgressHooksFor(ac)
	if hooks != nil && hooks.pollAddEgressSubscription != nil {
		return hooks.pollAddEgressSubscription(ac.client, registrationID)
	}
	return ac.client.PollAddSubscription(registrationID)
}

func (ac *AsyncConnect) shouldRetryEgressSubscription() bool {
	hooks := asyncConnectEgressHooksFor(ac)
	if hooks != nil && hooks.egressSubscriptionRetryNotReady != nil {
		return hooks.egressSubscriptionRetryNotReady()
	}
	return false
}

// CorrelationIDForTest exposes the active connect correlation id during connect tests.
func (ac *AsyncConnect) CorrelationIDForTest() int64 {
	if ac == nil {
		return conductor.NullCorrelationID
	}
	return ac.correlationID
}

// EgressSubscriptionForTest exposes the egress subscription during connect tests.
func (ac *AsyncConnect) EgressSubscriptionForTest() *aeron.Subscription {
	if ac == nil {
		return nil
	}
	return ac.egressSubscription
}

// ConcludeConfigForTest exercises concludeConfig during connect tests. It
// drops the owned-client monitor.
//
// ctx bounds owned transport attach; tests that inject Aeron or factories
// may pass context.Background().
func ConcludeConfigForTest(
	ctx context.Context,
	cfg Config,
) (Config, *aeron.Client, bool, error) {
	concluded, client, owns, _, err := concludeConfig(ctx, cfg)
	return concluded, client, owns, err
}

// ConfigForTest exposes the concluded cluster config during connect tests.
func (ac *AsyncConnect) ConfigForTest() Config {
	if ac == nil {
		return Config{}
	}
	return ac.cfg
}

func firstConnectedIngressPublicationForTest(memberMap MemberIngressMap) IngressPublication {
	return (&AsyncConnect{memberMap: memberMap}).firstConnectedIngressPublication()
}

// EgressRegIDForTest exposes the egress async add registration id during connect.
func (ac *AsyncConnect) EgressRegIDForTest() int64 {
	if ac == nil {
		return conductor.NullCorrelationID
	}
	return ac.egressRegID
}

func (ac *AsyncConnect) memberIngressForTest(memberID int32) (*MemberIngress, bool) {
	if ac == nil {
		return nil, false
	}
	return ac.memberMap.Lookup(memberID)
}

// MemberIngressRegIDForTest exposes a member async add registration id during connect.
func (ac *AsyncConnect) MemberIngressRegIDForTest(memberID int32) int64 {
	ingress, ok := ac.memberIngressForTest(memberID)
	if !ok {
		return conductor.NullCorrelationID
	}
	return ingress.RegistrationID
}

// SingleIngressRegIDForTest exposes the channel-only ingress async add registration id.
func (ac *AsyncConnect) SingleIngressRegIDForTest() int64 {
	return ac.MemberIngressRegIDForTest(channelOnlyMemberID)
}

// MemberIngressPublicationForTest exposes a resolved member ingress publication.
func (ac *AsyncConnect) MemberIngressPublicationForTest(memberID int32) IngressPublication {
	ingress, ok := ac.memberIngressForTest(memberID)
	if !ok {
		return nil
	}
	return ingress.Publication
}

func (ac *AsyncConnect) runPrepareForTest(fn func(*AsyncConnect) error) error {
	if ac == nil {
		return errNilAsyncConnect
	}
	return fn(ac)
}

// PrepareConnectRequestForTest exercises connect wire encoding during tests.
func (ac *AsyncConnect) PrepareConnectRequestForTest() error {
	return ac.runPrepareForTest((*AsyncConnect).prepareConnectRequest)
}

// PrepareChallengeResponseForTest exercises challenge wire encoding during tests.
func (ac *AsyncConnect) PrepareChallengeResponseForTest() error {
	return ac.runPrepareForTest((*AsyncConnect).prepareChallengeResponse)
}

// ConnectWireLengthForTest exposes the encoded connect wire length during tests.
func (ac *AsyncConnect) ConnectWireLengthForTest() int {
	if ac == nil {
		return 0
	}
	return ac.connectWireLength
}

// ConnectWireBufferForTest exposes the connect wire buffer during tests.
func (ac *AsyncConnect) ConnectWireBufferForTest() []byte {
	if ac == nil {
		return nil
	}
	return ac.connectWireBuffer
}

// PollSendMessageForTest exercises pollSendMessage during connect tests.
func (ac *AsyncConnect) PollSendMessageForTest() (*ConnectResult, error) {
	return ac.pollSendMessage()
}

type asyncConnectEgressHooks struct {
	pollAddEgressSubscription       func(*aeron.Client, int64) (*aeron.Subscription, bool, error)
	egressSubscriptionRetryNotReady func() bool
}

var asyncConnectEgressHooksMap = testhook.NewRegistry[*AsyncConnect, *asyncConnectEgressHooks]()

func setAsyncConnectEgressHooks(ac *AsyncConnect, hooks *asyncConnectEgressHooks) {
	if hooks == nil {
		asyncConnectEgressHooksMap.Delete(ac)
		return
	}
	asyncConnectEgressHooksMap.Store(ac, hooks)
}

func asyncConnectEgressHooksFor(ac *AsyncConnect) *asyncConnectEgressHooks {
	if ac == nil {
		return nil
	}
	return asyncConnectEgressHooksMap.Load(ac)
}

// SetEgressHooksForTest overrides the egress subscription poll and the
// retry-not-ready check for ac.
func (ac *AsyncConnect) SetEgressHooksForTest(
	tb testing.TB,
	pollAddEgressSubscription func(*aeron.Client, int64) (*aeron.Subscription, bool, error),
	egressSubscriptionRetryNotReady func() bool,
) {
	tb.Helper()

	if ac == nil {
		panic("cluster client: nil async connect")
	}

	setAsyncConnectEgressHooks(ac, &asyncConnectEgressHooks{
		pollAddEgressSubscription:       pollAddEgressSubscription,
		egressSubscriptionRetryNotReady: egressSubscriptionRetryNotReady,
	})
	tb.Cleanup(func() { setAsyncConnectEgressHooks(ac, nil) })
}
