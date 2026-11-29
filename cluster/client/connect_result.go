package client

import (
	"github.com/warrenguy/luas/aeron"
	"github.com/warrenguy/luas/idlestrategy"
	"github.com/warrenguy/luas/internal/transportfault"
)

// ConnectResult holds session handles and ids after a successful connect
// handshake.
//
// Ownership:
//   - On success, Poll moves the session resources into ConnectResult.
//     Discard AsyncConnect without Close. On failure, call AsyncConnect.Close.
//   - NewAeronCluster(result) moves IngressPublication, EgressSubscription,
//     and EgressImage into the session. When OwnsAeronClient is true, it also
//     moves Aeron. NewAeronCluster sets the moved fields on result to nil.
//   - After the move, only AeronCluster.Close releases those handles. Do not
//     Close them on result, or change MemberIngressMap entries.
type ConnectResult struct {
	ClusterSessionID int64

	// LeadershipTermID is a connect-time snapshot. After a leader change,
	// read AeronCluster.LeadershipTermID.
	LeadershipTermID int64

	// LeaderMemberID is a connect-time snapshot. After a leader change, read
	// AeronCluster.LeaderMemberID. Do not use it alone to look up
	// channel-only ingress.
	LeaderMemberID int32

	LeaderHeartbeatTimeoutNs int64

	IngressPublication IngressPublication
	EgressSubscription *aeron.Subscription
	EgressImage        *aeron.Image

	// MemberIngressMap holds the member ingress publications. The leader entry
	// aliases IngressPublication. When IngressEndpoints is unset, the map uses
	// synthetic member id 0. After NewAeronCluster, read
	// AeronCluster.MemberIngressMap. This map goes stale on a leader change.
	MemberIngressMap MemberIngressMap

	Aeron           *aeron.Client
	OwnsAeronClient bool
	Config          Config

	// transportFault reads the termination cause of a connect-owned client.
	// It is nil when the caller supplied Config.Aeron.
	transportFault *transportfault.Monitor

	// idleStrategy is the strategy that connect built for this session. It
	// is nil when AsyncConnect.Poll did not build the result.
	idleStrategy idlestrategy.IdleStrategy
}
