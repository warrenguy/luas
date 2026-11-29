//go:build testhooks

package consensus

import (
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/warrenguy/luas/aeron"
	"github.com/warrenguy/luas/aeron/cnc"
)

// append_position_test uses testhooks fixtures (boundLogPublisher,
// NewImageWithCommittedDataFrameForHooks), same as log_publisher_test and
// log_adapter_test.

func advancedLogPublisher(t *testing.T) (*LogPublisher, int64) {
	t.Helper()
	pub, _ := boundLogPublisher(t)
	pos := pub.AppendMessage(1, 2, 3, []byte("hi"))
	require.Positive(t, pos)
	require.Equal(t, int64(pos), pub.Position())
	return pub, int64(pos)
}

func adapterWithReceivedPosition(t *testing.T) (*LogAdapter, int64) {
	t.Helper()
	image, _ := aeron.NewImageWithCommittedDataFrameForHooks(t, 0, 0)
	want := image.ReceivedPosition()
	require.Positive(t, want)
	adapter := NewLogAdapter(0)
	adapter.SetImage(image)
	return adapter, want
}

// appendAgent wires the log publisher and adapter a LogAppendPosition reads.
func appendAgent(role Role, pub *LogPublisher, adapter *LogAdapter) *Agent {
	agent := NewAgent(AgentConfig{Role: role})
	agent.SetLogPublisher(pub)
	agent.SetLogAdapter(adapter)
	return agent
}

func TestLogAppendPosition_AppendPosition(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		src  func(t *testing.T) (*LogAppendPosition, int64)
	}{
		{
			name: "nil receiver",
			src: func(t *testing.T) (*LogAppendPosition, int64) {
				return nil, 0
			},
		},
		{
			name: "nil agent",
			src: func(t *testing.T) (*LogAppendPosition, int64) {
				return NewLogAppendPosition(nil), 0
			},
		},
		{
			name: "leader with bound publication",
			src: func(t *testing.T) (*LogAppendPosition, int64) {
				pub, pos := advancedLogPublisher(t)
				agent := appendAgent(RoleLeader, pub, NewLogAdapter(0))
				return NewLogAppendPosition(agent), pos
			},
		},
		{
			name: "leader unbound publication",
			src: func(t *testing.T) (*LogAppendPosition, int64) {
				agent := appendAgent(RoleLeader, NewLogPublisher(), NewLogAdapter(0))
				return NewLogAppendPosition(agent), 0
			},
		},
		{
			name: "leader nil publisher",
			src: func(t *testing.T) (*LogAppendPosition, int64) {
				agent := appendAgent(RoleLeader, nil, NewLogAdapter(0))
				return NewLogAppendPosition(agent), 0
			},
		},
		{
			name: "follower nil adapter",
			src: func(t *testing.T) (*LogAppendPosition, int64) {
				agent := appendAgent(RoleFollower, NewLogPublisher(), nil)
				return NewLogAppendPosition(agent), 0
			},
		},
		{
			name: "follower adapter no image",
			src: func(t *testing.T) (*LogAppendPosition, int64) {
				agent := appendAgent(RoleFollower, NewLogPublisher(), NewLogAdapter(0))
				return NewLogAppendPosition(agent), 0
			},
		},
		{
			name: "follower bound image",
			src: func(t *testing.T) (*LogAppendPosition, int64) {
				adapter, want := adapterWithReceivedPosition(t)
				agent := appendAgent(RoleFollower, NewLogPublisher(), adapter)
				return NewLogAppendPosition(agent), want
			},
		},
		{
			name: "candidate with bound image",
			src: func(t *testing.T) (*LogAppendPosition, int64) {
				adapter, want := adapterWithReceivedPosition(t)
				agent := appendAgent(RoleCandidate, NewLogPublisher(), adapter)
				return NewLogAppendPosition(agent), want
			},
		},
		{
			// Dual-bound: leader must ignore image received high-water.
			name: "leader ignores bound image",
			src: func(t *testing.T) (*LogAppendPosition, int64) {
				pub, pubPos := advancedLogPublisher(t)
				adapter, imagePos := adapterWithReceivedPosition(t)
				require.NotEqual(t, pubPos, imagePos)
				agent := appendAgent(RoleLeader, pub, adapter)
				return NewLogAppendPosition(agent), pubPos
			},
		},
		{
			// Dual-bound: follower must ignore publisher position.
			name: "follower ignores publisher position",
			src: func(t *testing.T) (*LogAppendPosition, int64) {
				pub, pubPos := advancedLogPublisher(t)
				adapter, imagePos := adapterWithReceivedPosition(t)
				require.NotEqual(t, pubPos, imagePos)
				agent := appendAgent(RoleFollower, pub, adapter)
				return NewLogAppendPosition(agent), imagePos
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			src, want := tt.src(t)
			requireAppendPosition(t, want, src)
		})
	}
}

func TestLogAppendPosition_roleSwitch(t *testing.T) {
	t.Parallel()

	pub, pubPos := advancedLogPublisher(t)
	adapter, imagePos := adapterWithReceivedPosition(t)
	require.NotEqual(t, pubPos, imagePos)

	agent := appendAgent(RoleFollower, pub, adapter)
	src := NewLogAppendPosition(agent)

	requireAppendPosition(t, imagePos, src)

	agent.RoleSet(RoleLeader)
	requireAppendPosition(t, pubPos, src)

	agent.RoleSet(RoleCandidate)
	requireAppendPosition(t, imagePos, src)
}

// Follower open wires the adapter before any image; join binds the image later.
func TestLogAppendPosition_followerSeesImageBind(t *testing.T) {
	t.Parallel()

	adapter := NewLogAdapter(0)
	agent := appendAgent(RoleFollower, NewLogPublisher(), adapter)
	src := NewLogAppendPosition(agent)
	requireAppendPosition(t, 0, src)

	image, _ := aeron.NewImageWithCommittedDataFrameForHooks(t, 0, 0)
	adapter.SetImage(image)
	requireAppendPosition(t, image.ReceivedPosition(), src)
}

// recordingAgent builds an agent with a recording id, a recording-active state,
// and a recording-derived append source over counters.
//
// Recording-active comes from fakeLogRecordingControl. Agent derives
// IsRecordingActive from the wired control and keeps no flag of its own. The
// recording id is set before the control goes active: SetLogRecordingID refuses
// an overwrite while active.
func recordingAgent(
	t *testing.T,
	role Role,
	recordingID int64,
	active bool,
	counters *cnc.CountersReader,
) *Agent {
	t.Helper()
	a := NewAgent(AgentConfig{
		Role:                      role,
		Commit:                    new(atomic.Int64),
		ThisMemberID:              1,
		LeadershipTermID:          1,
		LeaderHeartbeatIntervalNs: 100,
	})
	// Id before active: SetLogRecordingID refuses overwrite while active.
	a.SetLogRecordingID(recordingID)
	control := &fakeLogRecordingControl{active: active}
	a.SetLogRecordingControl(control)
	a.SetAppendSource(NewRecordingPosAppendPosition(a, counters, cnc.NullValue))
	return a
}

func TestRecordingPosAppendPosition_missingCounterMatrix(t *testing.T) {
	t.Parallel()

	const (
		seedRecordingID int64 = 77
		counterValue    int64 = 9600
	)

	notReadyNoWork := func(
		t *testing.T,
		role Role,
		a *Agent,
		pt *spyPositionTable,
		eg *recordingEgress,
		src *RecordingPosAppendPosition,
		wantLocalID int64,
		ticks []int64,
		wantFailure bool,
	) {
		t.Helper()
		requireAppendNotReady(t, src)
		require.Equal(t, wantLocalID, a.LocalLogRecordingID())

		for _, now := range ticks {
			require.Equal(t, 0, a.consensusWork(now))
		}
		if role == RoleLeader {
			require.Empty(t, pt.updates)
			require.Empty(t, pt.callOrder)
			require.Equal(t, int64(0), a.CommitPosition())
		} else {
			require.Empty(t, eg.appends)
		}
		if wantFailure {
			err := a.AppendRankFailure()
			require.Error(t, err)
			require.ErrorIs(t, err, ErrAppendPositionUnavailable)
			require.Contains(t, err.Error(), fmt.Sprintf("recording_id=%d", wantLocalID))
		} else {
			require.NoError(t, a.AppendRankFailure())
		}
	}

	wireSpies := func(a *Agent) (*spyPositionTable, *recordingEgress) {
		pt := &spyPositionTable{}
		eg := &recordingEgress{}
		a.SetPositions(pt)
		a.SetEgress(eg)
		return pt, eg
	}

	rows := []struct {
		name string
		// counterRecordingID keys the seeded counter; counterPresent omits it.
		counterRecordingID int64
		counterPresent     bool
		// agentRecordingID and active set the agent's recording state.
		agentRecordingID int64
		active           bool
		ticks            []int64
		wantReady        bool
		wantFailure      bool
	}{
		{
			name:               "pre_recording_cold_start",
			counterRecordingID: seedRecordingID,
			agentRecordingID:   nullValue,
			ticks:              []int64{0},
		},
		{
			// Id seeded, control inactive, counter gone (pre-start or after stop).
			name:               "pre_recording_id_seeded",
			counterRecordingID: seedRecordingID,
			agentRecordingID:   seedRecordingID,
			ticks:              []int64{0},
		},
		{
			// Stale counter must not rank or publish.
			name:               "stopped_id_retained_counter_present",
			counterRecordingID: seedRecordingID,
			counterPresent:     true,
			agentRecordingID:   seedRecordingID,
			ticks:              []int64{0},
		},
		{
			// Two ticks 1ms apart: under the 5s default bound.
			name:               "active_counter_absent_within_bound",
			counterRecordingID: seedRecordingID,
			agentRecordingID:   seedRecordingID,
			active:             true,
			ticks:              []int64{0, 1_000_000},
		},
		{
			// First tick opens the run. Second at 6s past bound marks failure.
			name:               "active_counter_absent_past_bound",
			counterRecordingID: seedRecordingID,
			agentRecordingID:   seedRecordingID,
			active:             true,
			ticks:              []int64{0, 6_000_000_000},
			wantFailure:        true,
		},
		{
			name:               "active_counter_found",
			counterRecordingID: seedRecordingID,
			counterPresent:     true,
			agentRecordingID:   seedRecordingID,
			active:             true,
			wantReady:          true,
		},
		{
			// Counter keys 78. Agent holds 77.
			name:               "active_counter_different_recording_id",
			counterRecordingID: seedRecordingID + 1,
			counterPresent:     true,
			agentRecordingID:   seedRecordingID,
			active:             true,
			ticks:              []int64{0},
		},
		{
			// Null id with active: early check; no scan match.
			name:               "active_null_recording_id",
			counterRecordingID: seedRecordingID,
			counterPresent:     true,
			agentRecordingID:   nullValue,
			active:             true,
			ticks:              []int64{0},
		},
	}

	roles := []Role{RoleLeader, RoleFollower}
	for _, tt := range rows {
		for _, role := range roles {
			t.Run(fmt.Sprintf("%s/%s", tt.name, role), func(t *testing.T) {
				t.Parallel()
				counters := countersWithRecordingPosition(
					t, tt.counterRecordingID, counterValue, tt.counterPresent,
				)
				a := recordingAgent(t, role, tt.agentRecordingID, tt.active, counters)
				pt, eg := wireSpies(a)
				src := a.AppendSource().(*RecordingPosAppendPosition)

				if !tt.wantReady {
					notReadyNoWork(
						t, role, a, pt, eg, src,
						tt.agentRecordingID, tt.ticks, tt.wantFailure,
					)
					return
				}

				requireAppendPosition(t, counterValue, src)
				require.Equal(t, 1, a.consensusWork(0))
				require.NoError(t, a.AppendRankFailure())
				if role == RoleLeader {
					require.Equal(t, []memberPositionUpdate{{
						memberID:         1,
						leadershipTermID: 1,
						logPosition:      counterValue,
					}}, pt.updates)
					require.Equal(t, counterValue, a.CommitPosition())
				} else {
					require.Equal(t, []appendPublishCall{{
						term: 1, pos: counterValue, flags: 0,
					}}, eg.appends)
				}
			})
		}
	}

	t.Run("nil_receiver", func(t *testing.T) {
		t.Parallel()
		requireAppendNotReady(t, (*RecordingPosAppendPosition)(nil))
	})
	t.Run("nil_agent_nil_counters", func(t *testing.T) {
		t.Parallel()
		requireAppendNotReady(t, NewRecordingPosAppendPosition(nil, nil, cnc.NullValue))
	})
}

func TestRecordingPosAppendPosition_matchesArchiveID(t *testing.T) {
	t.Parallel()

	const (
		recordingID  int64 = 77
		archiveID    int64 = 5
		otherArchive int64 = 6
	)

	// Two archives on one driver hold the same recording id. Slot 2 is an
	// unused scan stop.
	meta := make([]byte, 3*cnc.CounterMetadataLength)
	values := make([]byte, 3*cnc.CounterValueLength)
	for counterID, owner := range []int64{otherArchive, archiveID} {
		require.NoError(t, cnc.WriteRecordingPositionCounterRecord(
			meta,
			values,
			int32(counterID),
			cnc.CounterRecordAllocated,
			cnc.ArchiveRecordingPositionCounterTypeID,
			recordingID,
			1, // session
			"aeron:ipc",
			owner,
			100*(int64(counterID)+1),
		))
	}
	reader, err := cnc.NewCountersReader(meta, values)
	require.NoError(t, err)

	cases := []struct {
		name      string
		archiveID int64
		want      int64
	}{
		{name: "ownArchive", archiveID: archiveID, want: 200},
		{name: "anyArchive", archiveID: cnc.NullValue, want: 100},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			a := recordingAgent(t, RoleFollower, recordingID, true, reader)
			src := NewRecordingPosAppendPosition(a, reader, tc.archiveID)
			requireAppendPosition(t, tc.want, src)
		})
	}

	a := recordingAgent(t, RoleFollower, recordingID, true, reader)
	requireAppendNotReady(t, NewRecordingPosAppendPosition(a, reader, 9))
}
