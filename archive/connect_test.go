//go:build testhooks

package archive

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/warrenguy/luas/aeron"
	"github.com/warrenguy/luas/aeron/conductor"
	"github.com/warrenguy/luas/idlestrategy"
)

// connectTestHarnessDriver registers an await-loop step observer that completes pending
// driver adds and optional per-step control-response simulation while Connect blocks.
func connectTestHarnessDriver(
	t *testing.T,
	harness *aeron.AsyncConnectTestHarness,
	onStep func(ac *AsyncConnect),
) func() *AsyncConnect {
	t.Helper()

	var observedAC atomic.Pointer[AsyncConnect]
	SetConnectAsyncConnectObserverForTest(t, harness.Client, func(ac *AsyncConnect) {
		observedAC.Store(ac)
		registerConnectHarnessStepObserver(t, harness, ac, onStep)
	})
	return func() *AsyncConnect { return observedAC.Load() }
}

func registerConnectHarnessStepObserver(
	t *testing.T,
	harness *aeron.AsyncConnectTestHarness,
	ac *AsyncConnect,
	onStep func(ac *AsyncConnect),
) {
	t.Helper()
	if ac == nil {
		return
	}
	SetAwaitConnectStepObserverForTest(t, ac, func() {
		asyncConnectHarnessStep(t, harness, ac, func(h *aeron.AsyncConnectTestHarness) {
			h.RespondPendingAdds()
		})
		if onStep != nil {
			onStep(ac)
		}
	})
}

func connectConfigForTest(client *aeron.Client) Config {
	cfg := validConnectFixtureConfig()
	cfg.Aeron = client

	// Wall-clock NanoClock so ConnectTimeout can elapse in blocking connect tests.
	cfg.AeronConfig.NanoClock = nil
	return cfg
}

func ownedConnectConfigForTest(
	t *testing.T,
	harness *aeron.AsyncConnectTestHarness,
) Config {
	t.Helper()

	cfg := fixtureConnectConfigForTest(t, harness, true)

	// Wall-clock NanoClock so ConnectTimeout can elapse in blocking connect tests.
	cfg.AeronConfig.NanoClock = nil
	cfg.ConnectTimeout = time.Second
	return cfg
}

// fixtureConnectConfigForTest returns the fixture config on the harness
// client. With owned set, the connect owns that client and the construction
// hook forwards the connect ErrorHandler to the harness. Otherwise
// Config.Aeron supplies it. The fixture clock never advances, so the connect
// deadline never expires.
func fixtureConnectConfigForTest(
	t *testing.T,
	harness *aeron.AsyncConnectTestHarness,
	owned bool,
) Config {
	t.Helper()

	cfg := validConnectFixtureConfig()
	if !owned {
		cfg.Aeron = harness.Client
		return cfg
	}
	aeronDir := t.TempDir()
	SetConnectConstructionHooksForTest(t, aeronDir, func(cfg Config) (*aeron.Client, error) {
		harness.SetErrorHandler(cfg.AeronConfig.ErrorHandler)
		return harness.Client, nil
	})
	cfg.AeronDir = aeronDir
	return cfg
}

// newHarnessAsyncConnect returns a connect on the harness client. With owned
// set, the connect owns that client.
func newHarnessAsyncConnect(
	t *testing.T,
	owned bool,
) (*aeron.AsyncConnectTestHarness, *AsyncConnect) {
	t.Helper()

	harness := aeron.NewAsyncConnectTestHarness(t)
	ac, err := NewAsyncConnect(t.Context(), fixtureConnectConfigForTest(t, harness, owned))
	require.NoError(t, err)
	registerAsyncConnectClose(t, ac)
	require.Equal(t, owned, ac.OwnsAeronClient())
	return harness, ac
}

func requireAsyncConnectClosedAfterConnectFailure(t *testing.T, ac *AsyncConnect) {
	t.Helper()

	require.NotNil(t, ac)
	require.Nil(t, ac.ControlResponseSubscriptionForTest())
	_, pollErr := ac.Poll()
	require.EqualError(t, pollErr, "archive: async connect closed")
}

// TestNewAsyncConnect_ownIdleStrategyPerSession asserts that each session
// gets its own strategy, also when the second session reuses the first
// session's bound Config. A nil NewIdleStrategy gives each session a new
// default.
func TestNewAsyncConnect_ownIdleStrategyPerSession(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		factorySet bool
	}{
		{name: "factory", factorySet: true},
		{name: "nil factory", factorySet: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var built []idlestrategy.IdleStrategy
			_, first := newAsyncConnectFixture(t, func(cfg Config) Config {
				cfg.NewIdleStrategy = nil
				if tc.factorySet {
					cfg.NewIdleStrategy = func() idlestrategy.IdleStrategy {
						idle := &recordingControlIdleStrategy{}
						built = append(built, idle)
						return idle
					}
				}
				return cfg
			})
			registerAsyncConnectClose(t, first)

			_, second := newAsyncConnectFixture(t, func(Config) Config {
				return first.cfg
			})
			registerAsyncConnectClose(t, second)

			require.NotNil(t, first.cfg.idleStrategy)
			require.NotNil(t, second.cfg.idleStrategy)
			require.NotSame(t, first.cfg.idleStrategy, second.cfg.idleStrategy)

			if tc.factorySet {
				require.Len(t, built, 2)
				require.Same(t, built[0], first.cfg.idleStrategy)
				require.Same(t, built[1], second.cfg.idleStrategy)
			}
		})
	}
}

func TestNewClient_bindsIdleStrategyOnce(t *testing.T) {
	t.Parallel()

	calls := 0
	client := newClient(&ConnectResult{
		Config: Config{
			NewIdleStrategy: func() idlestrategy.IdleStrategy {
				calls++
				return &recordingControlIdleStrategy{}
			},
		}.Normalize(),
	})

	first := client.Config().idleStrategy
	require.Equal(t, 1, calls)
	require.Same(t, first, client.Config().idleStrategy)

	copied := newClient(&ConnectResult{Config: client.Config()})
	require.Equal(t, 2, calls)
	require.NotSame(t, first, copied.Config().idleStrategy)

	// A result from connect keeps its own strategy when the caller replaces
	// Config.
	connectIdle := &recordingControlIdleStrategy{}
	replaced := newClient(&ConnectResult{Config: client.Config(), idleStrategy: connectIdle})
	require.Equal(t, 2, calls)
	require.Same(t, connectIdle, replaced.Config().idleStrategy)
}

func TestNewClient_nilIdleStrategyFallsBackToDefault(t *testing.T) {
	t.Parallel()

	calls := 0
	client := newClient(&ConnectResult{
		Config: Config{
			NewIdleStrategy: func() idlestrategy.IdleStrategy {
				calls++
				return nil
			},
		}.Normalize(),
	})

	first := client.Config().idleStrategy
	require.NotNil(t, first)
	require.Same(t, first, client.Config().idleStrategy)
	require.Equal(t, 1, calls)
}

func TestNewAsyncConnect_rejectsNilIdleStrategy(t *testing.T) {
	t.Parallel()

	harness := aeron.NewAsyncConnectTestHarness(t)
	cfg := validConnectFixtureConfig()
	cfg.Aeron = harness.Client
	cfg.NewIdleStrategy = func() idlestrategy.IdleStrategy { return nil }

	ac, err := NewAsyncConnect(t.Context(), cfg)
	require.Nil(t, ac)
	require.EqualError(t, err, "archive: NewIdleStrategy returned nil")
}

func TestAwaitArchiveConnect_idleStrategyPacing(t *testing.T) {
	t.Parallel()

	t.Run("success", func(t *testing.T) {
		t.Parallel()

		idle := &recordingControlIdleStrategy{}
		harness, ac := newAsyncConnectFixture(t, func(cfg Config) Config {
			cfg = connectConfigForTest(cfg.Aeron)
			cfg.NewIdleStrategy = func() idlestrategy.IdleStrategy { return idle }
			return cfg
		})
		t.Cleanup(func() { _ = ac.Close() })

		var steps int
		registerConnectHarnessStepObserver(t, harness, ac, func(ac *AsyncConnect) {
			steps++
			if steps < 3 {
				return
			}
			writeConnectHandshakeResponses(t, ac)
		})

		result, err := awaitConnect(t.Context(), ac)
		require.NoError(t, err)
		require.NotNil(t, result)
		require.Positive(t, idle.totalIdleCalls)
		require.Equal(t, 1, idle.resetCalls)
	})

	t.Run("timeout", func(t *testing.T) {
		t.Parallel()

		idle := &recordingControlIdleStrategy{}
		harness, ac := newAsyncConnectFixture(t, func(cfg Config) Config {
			cfg = connectConfigForTest(cfg.Aeron)
			cfg.NewIdleStrategy = func() idlestrategy.IdleStrategy { return idle }
			return cfg
		})
		t.Cleanup(func() { _ = ac.Close() })

		registerConnectHarnessStepObserver(t, harness, ac, func(ac *AsyncConnect) {
			if ac.ControlResponseSubscriptionForTest() != nil {
				ac.deadlineNs = ac.nanoClock() - 1
			}
		})

		_, err := awaitConnect(t.Context(), ac)
		require.Error(t, err)
		require.Positive(t, idle.totalIdleCalls)
		require.Equal(t, 1, idle.resetCalls)
	})
}

func TestAwaitArchiveConnect_success(t *testing.T) {
	t.Parallel()

	harness, ac := newAsyncConnectFixture(t, func(cfg Config) Config { return cfg })
	t.Cleanup(func() { _ = ac.Close() })

	registerConnectHarnessStepObserver(t, harness, ac, func(ac *AsyncConnect) {
		writeConnectHandshakeResponses(t, ac)
	})

	result, err := awaitConnect(t.Context(), ac)
	require.NoError(t, err)
	require.NotNil(t, result)
	require.NotNil(t, result.ControlSubscription)
	require.True(t, result.ControlSubscription.IsConnected())
	require.NotNil(t, result.ControlPublication)
	require.True(t, result.ControlPublication.IsConnected())
}

// TestAwaitArchiveConnect_oneTickPerStep asserts that the transport client
// gets one DoWork per await step. Connect ticks a caller-supplied client.
// Poll ticks a connect-owned client.
func TestAwaitArchiveConnect_oneTickPerStep(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		owned bool
	}{
		{name: "owned", owned: true},
		{name: "caller_supplied", owned: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			harness, ac := newHarnessAsyncConnect(t, tc.owned)
			var ticks int
			harness.SetDoWorkAfterHook(func() { ticks++ })

			// The observer reads the tick count before each step and cancels
			// the loop after four steps. It never calls DoWork.
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var observed []int
			SetAwaitConnectStepObserverForTest(t, ac, func() {
				observed = append(observed, ticks)
				if len(observed) == 4 {
					cancel()
				}
			})

			result, err := awaitConnect(ctx, ac)
			require.ErrorIs(t, err, context.Canceled)
			require.Nil(t, result)
			require.Equal(t, []int{0, 1, 2, 3}, observed)
		})
	}
}

func TestConnect_canceled(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		owned     bool
		preCancel bool
	}{
		{name: "already_canceled", preCancel: true},
		{name: "owned_client_already_canceled", owned: true, preCancel: true},
		{name: "canceled_during_handshake"},
		{name: "owned_client_canceled_during_handshake", owned: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			harness := aeron.NewAsyncConnectTestHarness(t)
			var cfg Config
			if tc.owned {
				cfg = ownedConnectConfigForTest(t, harness)
			} else {
				cfg = connectConfigForTest(harness.Client)
			}

			cancelCtx, cancel := context.WithCancel(t.Context())
			var onStep func(*AsyncConnect)
			if tc.preCancel {
				cancel()
			} else {
				t.Cleanup(cancel)
				cfg.ConnectTimeout = time.Minute
				var steps int
				onStep = func(*AsyncConnect) {
					steps++
					if steps >= 3 {
						cancel()
					}
				}
			}
			observedAC := connectTestHarnessDriver(t, harness, onStep)

			_, err := Connect(cancelCtx, cfg)
			require.ErrorIs(t, err, context.Canceled)
			requireAsyncConnectClosedAfterConnectFailure(t, observedAC())

			// Connect closes the transport client only when it constructed it.
			require.Equal(t, tc.owned, aeron.ClientIsClosedForTest(harness.Client))
		})
	}
}

func TestConnect_contextDeadline(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		connectTimeout  time.Duration
		ctxTimeout      time.Duration
		preExpired      bool
		wantErr         error
		wantErrContains string
	}{
		{
			name:           "preExpired",
			connectTimeout: time.Minute,
			preExpired:     true,
			wantErr:        context.DeadlineExceeded,
		},
		{
			name:           "ctxDeadlineSooner",
			connectTimeout: time.Minute,
			ctxTimeout:     5 * time.Millisecond,
			wantErr:        context.DeadlineExceeded,
		},
		{
			name:            "connectTimeoutSooner",
			connectTimeout:  5 * time.Millisecond,
			ctxTimeout:      time.Minute,
			wantErrContains: "archive: connect timeout",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			harness := aeron.NewAsyncConnectTestHarness(t)
			cfg := connectConfigForTest(harness.Client)
			cfg.ConnectTimeout = tc.connectTimeout

			var connectCtx context.Context
			var cancel context.CancelFunc
			if tc.preExpired {
				connectCtx, cancel = context.WithDeadline(
					t.Context(),
					time.Now().Add(-time.Second),
				)
			} else {
				connectCtx, cancel = context.WithTimeout(t.Context(), tc.ctxTimeout)
			}
			defer cancel()

			observedAC := connectTestHarnessDriver(t, harness, nil)

			_, err := Connect(connectCtx, cfg)

			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			} else {
				require.ErrorContains(t, err, tc.wantErrContains)
			}
			requireAsyncConnectClosedAfterConnectFailure(t, observedAC())
		})
	}
}

func TestConnect_invalidConfig(t *testing.T) {
	t.Parallel()

	harness := aeron.NewAsyncConnectTestHarness(t)

	tests := []struct {
		name    string
		archive Config
		wantErr string
	}{
		{
			name:    "missingAeronDir",
			archive: Config{},
			wantErr: "archive: AeronDir is required when Aeron is not set",
		},
		{
			name: "negativeConnectTimeout",
			archive: Config{
				Aeron:          harness.Client,
				ConnectTimeout: -time.Second,
			},
			wantErr: "archive: ConnectTimeout must be positive",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, err := Connect(t.Context(), tc.archive)
			require.EqualError(t, err, tc.wantErr)
		})
	}
}

func TestConnect_contextWinsOverConnectTimeoutOnPollError(t *testing.T) {
	t.Parallel()

	harness := aeron.NewAsyncConnectTestHarness(t)
	cfg := connectConfigForTest(harness.Client)
	cfg.ConnectTimeout = time.Minute

	connectCtx, cancel := context.WithCancel(t.Context())
	defer cancel()

	connectTestHarnessDriver(t, harness, func(ac *AsyncConnect) {
		if ac.ControlResponseSubscriptionForTest() == nil {
			return
		}
		ac.deadlineNs = ac.nanoClock() - 1
		cancel()
	})

	_, err := Connect(connectCtx, cfg)
	require.ErrorIs(t, err, context.Canceled)
	require.NotContains(t, err.Error(), "connect timeout")
}

func TestConnect_successWinsOverConcurrentCancel(t *testing.T) {
	t.Parallel()

	harness := aeron.NewAsyncConnectTestHarness(t)
	cfg := connectConfigForTest(harness.Client)
	cfg.ConnectTimeout = time.Minute

	connectCtx, cancel := context.WithCancel(t.Context())
	defer cancel()

	connectTestHarnessDriver(t, harness, func(ac *AsyncConnect) {
		switch ac.State() {
		case ConnectStateConcludeConnect:
			cancel()
		default:
			writeConnectHandshakeResponses(t, ac)
		}
	})

	archive, err := Connect(connectCtx, cfg)
	require.NoError(t, err)
	require.NotNil(t, archive)
	t.Cleanup(func() { _ = archive.Close() })

	require.Equal(t, asyncConnectFixtureControlSessionID, archive.ControlSessionID())
}

func transmitClientTimeout(t testing.TB, harness *aeron.AsyncConnectTestHarness) {
	t.Helper()

	require.NoError(t, harness.TransmitClientTimeout())
}

// transmitUnmappableImage broadcasts an available image for sub whose log
// file does not exist. The next harness client DoWork reports the map failure
// and keeps the client running.
func transmitUnmappableImage(
	t *testing.T,
	harness *aeron.AsyncConnectTestHarness,
	sub *aeron.Subscription,
) {
	t.Helper()

	event := conductor.AvailableImage{
		CorrelationID:              9001,
		SessionID:                  9002,
		StreamID:                   sub.StreamID(),
		SubscriptionRegistrationID: sub.RegistrationID(),
		LogFileName:                filepath.Join(harness.MediaDriverDir, "missing.logbuffer"),
		SourceIdentity:             "aeron:ipc",
	}
	require.NoError(t, harness.Fixture().Transmit(
		conductor.OnAvailableImage,
		conductor.AvailableImageBytes(event),
	))
}

// connectHarnessSession runs Connect over the harness client. Cleanup closes
// the session.
func connectHarnessSession(
	t *testing.T,
	harness *aeron.AsyncConnectTestHarness,
	cfg Config,
) *Client {
	t.Helper()

	connectTestHarnessDriver(t, harness, func(ac *AsyncConnect) {
		writeConnectHandshakeResponses(t, ac)
	})
	session, err := Connect(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = session.Close() })
	return session
}

func requireTransportFaultClosed(
	t testing.TB,
	harness *aeron.AsyncConnectTestHarness,
	session *Client,
	cause error,
) {
	t.Helper()

	require.True(t, session.IsClosed())
	require.ErrorIs(t, session.TransportFault(), ErrTransportTerminating)
	require.ErrorIs(t, session.TransportFault(), cause)
	require.True(t, aeron.ClientIsClosedForTest(harness.Client))
}

func requireSessionOpen(t *testing.T, session *Client) {
	t.Helper()

	require.False(t, session.IsClosed())
	require.NoError(t, session.TransportFault())
}

func requireOwnedStoredCause(t testing.TB, fixture faultFixture, err error) {
	t.Helper()

	requireTransportFaultClosed(t, fixture.harness, fixture.session, conductor.ErrClientTimeout)
	require.Equal(t, fixture.session.TransportFault(), err)
}

type faultFixture struct {
	harness    *aeron.AsyncConnectTestHarness
	session    *Client
	callerErrs *[]error
}

// transmitClientTimeoutOnDoWork broadcasts a client timeout after DoWork call
// broadcastCall. It returns the DoWork call count.
func transmitClientTimeoutOnDoWork(
	t testing.TB,
	harness *aeron.AsyncConnectTestHarness,
	broadcastCall int,
) *int {
	t.Helper()

	var doWorkCalls int
	harness.SetDoWorkAfterHook(func() {
		doWorkCalls++
		if doWorkCalls == broadcastCall {
			transmitClientTimeout(t, harness)
		}
	})

	return &doWorkCalls
}

func runInFlightFault(t testing.TB, fixture faultFixture, call func() error) error {
	t.Helper()

	// Phase: the offer retry runs DoWork 1. The await loop runs DoWork 2. The
	// hook then broadcasts the client timeout. DoWork 3 terminates the client.
	doWorkCalls := transmitClientTimeoutOnDoWork(t, fixture.harness, 2)
	err := call()
	require.Equal(t, 3, *doWorkCalls)

	return err
}

func requireOwnedInFlightFault(t testing.TB, fixture faultFixture, call func() error) {
	t.Helper()

	requireOwnedStoredCause(t, fixture, runInFlightFault(t, fixture, call))
}

// TestClient_ownedClientFaultClosesSession asserts that a fault that
// terminates the connect-owned transport client closes the session on the
// next poll or blocking call. A per-resource fault and a caller-supplied
// client leave the session open.
func TestClient_ownedClientFaultClosesSession(t *testing.T) {
	t.Parallel()

	const stopStreamID int32 = 1001
	stopChannel := []byte("aeron:ipc")

	tests := []struct {
		name           string
		callerHandler  bool
		callerSupplied bool
		run            func(*testing.T, faultFixture)
	}{
		{
			name: "default_handler_client_timeout",
			run: func(t *testing.T, fixture faultFixture) {
				transmitClientTimeout(t, fixture.harness)
				fixture.harness.DoWork()
				require.Zero(t, fixture.session.Poll())
				requireTransportFaultClosed(t, fixture.harness, fixture.session, conductor.ErrClientTimeout)
				require.False(t, fixture.session.IsConnected())
			},
		},
		{
			name:          "caller_handler_client_timeout",
			callerHandler: true,
			run: func(t *testing.T, fixture faultFixture) {
				transmitClientTimeout(t, fixture.harness)
				fixture.harness.DoWork()
				require.Len(t, *fixture.callerErrs, 1)
				require.ErrorIs(t, (*fixture.callerErrs)[0], conductor.ErrClientTimeout)
				require.Zero(t, fixture.session.Poll())
				requireTransportFaultClosed(t, fixture.harness, fixture.session, conductor.ErrClientTimeout)
			},
		},
		{
			name: "per_resource_error_keeps_session",
			run: func(t *testing.T, fixture faultFixture) {
				transmitUnmappableImage(t, fixture.harness, fixture.session.controlSubscription)
				fixture.harness.DoWork()
				fixture.session.Poll()
				requireSessionOpen(t, fixture.session)
				require.False(t, fixture.harness.Client.IsTerminating())
			},
		},
		{
			name:          "per_resource_error_caller_handler_keeps_session",
			callerHandler: true,
			run: func(t *testing.T, fixture faultFixture) {
				transmitUnmappableImage(t, fixture.harness, fixture.session.controlSubscription)
				fixture.harness.DoWork()
				require.Len(t, *fixture.callerErrs, 1)
				require.ErrorIs(t, (*fixture.callerErrs)[0], conductor.ErrLogBufferMapFailed)
				fixture.session.Poll()
				requireSessionOpen(t, fixture.session)
				require.False(t, fixture.harness.Client.IsTerminating())
			},
		},
		{
			name:           "caller_supplied_client_unchanged",
			callerHandler:  true,
			callerSupplied: true,
			run: func(t *testing.T, fixture faultFixture) {
				transmitClientTimeout(t, fixture.harness)
				fixture.harness.DoWork()
				require.Len(t, *fixture.callerErrs, 1)
				fixture.session.Poll()
				requireSessionOpen(t, fixture.session)
				require.False(t, fixture.session.IsConnected())
				require.False(t, aeron.ClientIsClosedForTest(fixture.harness.Client))
			},
		},
		{
			name: "blocking_call_after_fault",
			run: func(t *testing.T, fixture faultFixture) {
				transmitClientTimeout(t, fixture.harness)

				// Phase: the offer loop's first DoWork terminates the client.
				var doWorkCalls int
				fixture.harness.SetDoWorkAfterHook(func() { doWorkCalls++ })
				err := fixture.session.StopRecording(t.Context(), stopStreamID, stopChannel)
				requireOwnedStoredCause(t, fixture, err)
				require.Equal(t, 1, doWorkCalls)
			},
		},
		{
			name: "await_in_flight_fault",
			run: func(t *testing.T, fixture faultFixture) {
				requireOwnedInFlightFault(t, fixture, func() error {
					return fixture.session.StopRecording(t.Context(), stopStreamID, stopChannel)
				})
			},
		},
		{
			name: "list_recording_await_in_flight_fault",
			run: func(t *testing.T, fixture faultFixture) {
				requireOwnedInFlightFault(t, fixture, func() error {
					_, err := fixture.session.ListRecording(t.Context(), 1)
					return err
				})
			},
		},
		{
			name: "signal_await_in_flight_fault",
			run: func(t *testing.T, fixture faultFixture) {
				tracker := NewStopSignalTracker(fixture.session.controlSessionID, -1)
				requireOwnedInFlightFault(t, fixture, func() error {
					return fixture.session.StopRecordingAwaitSignal(
						t.Context(),
						stopStreamID,
						stopChannel,
						tracker,
					)
				})
			},
		},
		{
			name: "control_offer_retry_fault",
			run: func(t *testing.T, fixture faultFixture) {
				// Phase: the DoWork before the offer broadcasts the timeout. The
				// DoWork after BackPressured terminates the client. The fault
				// check after that DoWork returns the cause.
				doWorkCalls := transmitClientTimeoutOnDoWork(t, fixture.harness, 1)
				var offers int
				pos, err := fixture.session.ControlOfferUntilPositive(
					t.Context(),
					ControlOfferConfig{IdleStrategy: idlestrategy.NoOp},
					func() aeron.OfferResult {
						offers++
						return aeron.BackPressured
					},
				)
				require.Zero(t, pos)
				requireOwnedStoredCause(t, fixture, err)
				require.Equal(t, 2, *doWorkCalls)
				require.Equal(t, 1, offers)
			},
		},
		{
			name:           "caller_supplied_await_fault",
			callerHandler:  true,
			callerSupplied: true,
			run: func(t *testing.T, fixture faultFixture) {
				err := runInFlightFault(t, fixture, func() error {
					return fixture.session.StopRecording(t.Context(), stopStreamID, stopChannel)
				})
				require.ErrorIs(t, err, ErrTransportTerminating)
				require.NotErrorIs(t, err, conductor.ErrClientTimeout)
				requireSessionOpen(t, fixture.session)
				require.Len(t, *fixture.callerErrs, 1)
				require.ErrorIs(t, (*fixture.callerErrs)[0], conductor.ErrClientTimeout)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			harness := aeron.NewAsyncConnectTestHarness(t)
			var callerErrs []error
			var callerHandler func(error)
			if tc.callerHandler {
				callerHandler = func(err error) { callerErrs = append(callerErrs, err) }
			}
			var cfg Config
			if tc.callerSupplied {
				harness.SetErrorHandler(callerHandler)
				cfg = connectConfigForTest(harness.Client)
			} else {
				cfg = ownedConnectConfigForTest(t, harness)
				cfg.AeronConfig.ErrorHandler = callerHandler
			}
			cfg.ConnectTimeout = time.Minute
			session := connectHarnessSession(t, harness, cfg)
			requireSessionOpen(t, session)

			tc.run(t, faultFixture{
				harness:    harness,
				session:    session,
				callerErrs: &callerErrs,
			})
		})
	}
}

// TestConnect_ownedClientFaultFailsConnect asserts that a fault during the
// handshake fails Connect with the cause and closes the owned client.
func TestConnect_ownedClientFaultFailsConnect(t *testing.T) {
	t.Parallel()

	harness := aeron.NewAsyncConnectTestHarness(t)
	cfg := ownedConnectConfigForTest(t, harness)
	cfg.ConnectTimeout = time.Minute

	var steps int
	observedAC := connectTestHarnessDriver(t, harness, func(*AsyncConnect) {
		steps++
		if steps == 3 {
			transmitClientTimeout(t, harness)
		}
	})

	session, err := Connect(t.Context(), cfg)
	require.Nil(t, session)
	require.ErrorIs(t, err, ErrTransportTerminating)
	require.ErrorIs(t, err, conductor.ErrClientTimeout)
	requireAsyncConnectClosedAfterConnectFailure(t, observedAC())
	require.True(t, aeron.ClientIsClosedForTest(harness.Client))
}
