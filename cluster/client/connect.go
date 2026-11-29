package client

import (
	"context"

	"github.com/warrenguy/luas/aeron"
)

// Connect runs the blocking cluster handshake and returns a connected
// AeronCluster session.
//
// Before each AsyncConnect.Poll, Connect calls DoWork on a caller-supplied
// client in invoker mode.
//
// Connect loops until the handshake completes, ctx is done, or MessageTimeout
// elapses. Each step paces with the session idle strategy.
//
// When cfg.Aeron is nil, ctx also bounds owned transport attach (CnC ready
// and driver heartbeat) via NewAsyncConnect. Shared Aeron skips that wait.
//
// Do not normalize cfg before Connect.
//
// Requires a non-nil EgressHandler on cfg.
//
// Set cfg.Aeron to share the transport client with the session. When Aeron is
// nil, Connect creates an owned client. AeronCluster.Close releases it.
//
// On failure, Connect releases partial resources.
//
// Returns ctx.Err() when the context is done before the handshake completes.
// Connect timeout errors apply only while ctx is active. A handshake that
// completes on the iteration that cancels ctx still returns a session.
//
// Not safe for concurrent use during connect.
func Connect(
	ctx context.Context,
	cfg Config,
) (*AeronCluster, error) {
	if err := cfg.Normalize().Validate(); err != nil {
		return nil, err
	}

	connect, err := NewAsyncConnect(ctx, cfg)
	if err != nil {
		return nil, err
	}

	notifyConnectAsyncConnectObserver(connect)

	result, err := awaitClusterConnect(ctx, connect)
	if err != nil {
		_ = connect.Close()
		return nil, err
	}

	session, err := newAeronClusterForConnect(result)
	if err != nil {
		releaseConnectResult(result)
		return nil, err
	}
	return session, nil
}

func awaitClusterConnect(
	ctx context.Context,
	connect *AsyncConnect,
) (*ConnectResult, error) {
	idle := connect.cfg.idleStrategy
	defer idle.Reset()

	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		notifyAwaitClusterConnectStepObserver(connect)
		if !connect.ownsAeronClient && connect.client.HasConductorInvoker() {
			connect.client.DoWork()
		}
		result, err := connect.Poll()
		if err != nil {
			return nil, aeron.PreferContextError(ctx, err)
		}
		if result != nil {
			return result, nil
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		idle.Idle(0)
	}
}

func releaseConnectResult(result *ConnectResult) {
	if result == nil {
		return
	}

	// concludeConnect already drained pending adds and zeroed wire buffers.
	client := result.Aeron
	result.MemberIngressMap.closeAll(client)

	// Poll success always sets MemberIngressMap; nil map is test-only partial results.
	if result.MemberIngressMap == nil && result.IngressPublication != nil {
		_ = result.IngressPublication.Close()
	}
	if result.EgressSubscription != nil {
		_ = result.EgressSubscription.Close()
	}
	if result.OwnsAeronClient && client != nil {
		_ = client.Close()
	}
}
