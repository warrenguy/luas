package consensus

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/warrenguy/luas/cluster/codecs"
	"github.com/warrenguy/luas/cluster/codecs/clusterwire"
)

// defaultServiceControlFragmentLimit is the max fragments drained per
// [Agent.pollServiceControl] poll. Shares the consensus ingress batch size.
const defaultServiceControlFragmentLimit = defaultConsensusIngressFragmentLimit

// spyChannelPrefix marks a subscription that spies a publication. Applied to
// non-IPC leader log channels in JoinLog.
const spyChannelPrefix = "aeron-spy:"

// ipcChannelMedia is the IPC channel media prefix used for JoinLog spy policy.
const ipcChannelMedia = "aeron:ipc"

// ErrServiceControlUnbound reports a publish path called with no service
// control publication bound (ServiceCount 0 or module not open).
var ErrServiceControlUnbound = errors.New(
	"consensus: service control publication is not bound",
)

// ErrServiceStartFailed reports a service start ack whose RelevantID is
// NULL_VALUE.
var ErrServiceStartFailed = errors.New("consensus: service start failed")

// ErrServicePublish reports a terminal publication code on the service
// control publish path.
var ErrServicePublish = errors.New("consensus: service control publish failed")

// SetServiceIngress replaces the service control poller (stream 105).
//
// Concurrency: invoker-only. Do not call while [Agent.DoWork] runs.
//
// Nil is allowed. [Agent.pollServiceControl] returns 0 until rewired.
func (a *Agent) SetServiceIngress(ingress ConsensusIngress) {
	a.serviceIngress = ingress
}

// ServiceIngress returns the wired service control ingress, or nil.
func (a *Agent) ServiceIngress() ConsensusIngress {
	return a.serviceIngress
}

// SetServiceProxy binds or replaces the service control publisher. Nil is
// allowed.
//
// Behaviour:
//   - JoinLog publish is a silent no-op while nil (return 0; no wait; no
//     failure mark)
//   - [Agent.RequestServiceAck] returns [ErrServiceControlUnbound] while nil
//   - pendingJoinLog survives nil and rebind
//
// Concurrency: invoker-only. Do not call while [Agent.DoWork] runs.
func (a *Agent) SetServiceProxy(p *ServiceProxy) {
	a.serviceProxy = p
}

// ServiceProxy returns the wired publisher, or nil.
func (a *Agent) ServiceProxy() *ServiceProxy {
	return a.serviceProxy
}

// SetLocalLogStream sets the channel and stream id the leader JoinLog
// advertises.
//
// Concurrency: call from the goroutine that runs [Agent.DoWork]. Not safe
// from other goroutines.
func (a *Agent) SetLocalLogStream(channel string, streamID int32) {
	a.localLogChannel = channel
	a.localLogStreamID = streamID
}

// SetLeaderLogRecordingChannel sets the channel the leader LOCAL recording
// start uses. Empty selects the control's configured live log channel.
//
// Concurrency: call from the goroutine that runs [Agent.DoWork]. Not safe
// from other goroutines.
func (a *Agent) SetLeaderLogRecordingChannel(channel string) {
	a.leaderLogRecordingChannel = channel
}

// LeaderLogRecordingChannel returns the channel the leader LOCAL recording
// start uses.
//
// Concurrency: call from the goroutine that runs [Agent.DoWork]. Not safe
// from other goroutines.
func (a *Agent) LeaderLogRecordingChannel() string {
	return a.leaderLogRecordingChannel
}

// PendingServiceAckWaits returns the queued coordination wait count.
//
// Concurrency: invoker-only.
func (a *Agent) PendingServiceAckWaits() int {
	return len(a.serviceAckWaits)
}

// ExpectedAckPosition returns the first queued wait position, or -1 (the
// package nullValue sentinel) when no wait is queued.
//
// Concurrency: invoker-only.
func (a *Agent) ExpectedAckPosition() int64 {
	if len(a.serviceAckWaits) == 0 {
		return nullValue
	}
	return a.serviceAckWaits[0]
}

// HasPendingJoinLog reports an unpublished JoinLog awaiting retry.
//
// Concurrency: invoker-only.
func (a *Agent) HasPendingJoinLog() bool {
	return a.pendingJoinLog != nil
}

// ServicePublishFailure returns the first terminal publish failure on the
// stream 104 publish path, or nil. The failure wraps [ErrServicePublish].
//
// Behaviour:
//   - marked once, never cleared
//   - a mark ends the member. Full contract on [Agent.TerminationError].
//
// Concurrency: invoker-only.
func (a *Agent) ServicePublishFailure() error {
	return a.servicePublishFailure
}

// RequestServiceAck publishes RequestServiceAck (template 108) at logPosition
// and queues a coordination wait for the matching acks.
//
// Callers should pass a committed position the services will observe exactly.
//
// Concurrency: call from the goroutine that runs [Agent.DoWork]. Not safe from
// other goroutines.
//
// Returns an error when:
//   - no service proxy is bound ([ErrServiceControlUnbound])
//   - serviceAckFailure is marked (returns that failure)
//   - the module state is TERMINATING, or the member has ended
//     ([errTerminationInProgress])
//   - a snapshot action wait or its module snapshot take is pending
//     ([errSnapshotActionPending])
//   - the publish returns a non-positive code after the attempt budget
//
// On error no wait is queued. RequestServiceAck does not store a pending
// retry.
func (a *Agent) RequestServiceAck(logPosition int64) error {
	if a.serviceProxy == nil {
		return ErrServiceControlUnbound
	}
	if a.serviceAckFailure != nil {
		return a.serviceAckFailure
	}
	if a.moduleState == ModuleStateTerminating || a.termination != nil {
		return errTerminationInProgress
	}
	if a.HasPendingSnapshotAction() {
		return errSnapshotActionPending
	}
	pos := a.serviceProxy.PublishRequestServiceAck(logPosition)
	if pos <= 0 {
		return fmt.Errorf(
			"consensus: request service ack publish failed: code=%d",
			pos,
		)
	}
	a.serviceAckWaits = append(a.serviceAckWaits, logPosition)
	return nil
}

// AwaitServiceStart queues the service start wait at logPosition as the
// first coordination wait. startHandler runs once when the wait pops.
//
// Returns an error when startHandler is nil or a wait is already queued. The
// start wait must sit first in the FIFO.
//
// Concurrency: invoker-only.
func (a *Agent) AwaitServiceStart(logPosition int64, startHandler func()) error {
	if startHandler == nil {
		return errors.New("consensus: service start handler is nil")
	}
	if len(a.serviceAckWaits) > 0 {
		return errors.New("consensus: service start wait is already queued")
	}
	a.serviceAckWaits = append(a.serviceAckWaits, logPosition)
	a.serviceStartHandler = startHandler
	return nil
}

// serviceControlWork consumes the first coordination wait when every service's
// first queued entry has reached the wait position.
//
// The snapshot take and the service start check read first RelevantIDs, so
// both run before popServiceAckWait. [Agent.snapshotTakeWork] advances the
// take.
//
// A termination wait matches acks at the first queue 0 position, which may
// sit past the wait position. Its pop skips the snapshot take and
// dropAbandonedSnapshotLeftovers.
//
// A service start wait always runs the start handler. A NULL_VALUE RelevantID
// then marks [ErrServiceStartFailed].
//
// Concurrency: call from the goroutine that runs [Agent.DoWork]. Not safe from
// other goroutines.
//
// Returns 1 when the call consumes a wait, else 0.
func (a *Agent) serviceControlWork() int {
	if a.serviceAckFailure != nil || len(a.serviceAckWaits) == 0 {
		return 0
	}
	head := a.serviceAckWaits[0]

	reach := head
	terminationPop := a.serviceTermination == serviceTerminationWaitQueued &&
		len(a.serviceAckWaits) == 1
	if terminationPop {
		first, ok := a.serviceAcks.firstLogPosition()
		if !ok {
			return 0
		}

		if first < head {
			a.markServiceAckFailure(fmt.Errorf(
				"%w: termination ack at %d below termination position %d",
				ErrServiceAckOutOfSequence, first, head,
			))
			return 0
		}

		reach = first
	}

	ok, err := a.hasReachedServiceAcks(reach)
	if err != nil {
		a.markServiceAckFailure(err)
		return 0
	}

	if !ok {
		return 0
	}

	if terminationPop {
		a.popServiceAckWait()
		a.serviceTermination = serviceTerminationIdle
		a.handleServicesTerminated(reach)
		return 1
	}

	startHandler := a.serviceStartHandler
	nullServiceID := -1
	if startHandler != nil {
		nullServiceID = slices.Index(a.serviceAcks.firstRelevantIDs(), nullValue)
	}
	snapshotPop := a.snapshotWaitPosition != 0 && head == a.snapshotWaitPosition
	if snapshotPop {
		a.buildSnapshotTake(head)
	}
	a.popServiceAckWait()

	if snapshotPop {
		a.snapshotWaitPosition = 0
	}

	if startHandler != nil {
		a.serviceStartHandler = nil
		startHandler()
		if nullServiceID >= 0 {
			a.markServiceAckFailure(fmt.Errorf(
				"%w: service %d acked NULL_VALUE",
				ErrServiceStartFailed,
				nullServiceID,
			))
		}
	}
	a.dropAbandonedSnapshotLeftovers(head)
	return 1
}

// popServiceAckWait drops one matched ack from each queue, then the head wait.
//
// Call only after hasReachedServiceAcks returns true. The pop keeps capacity,
// so the next append does not allocate.
func (a *Agent) popServiceAckWait() {
	a.removeServiceAckHead()
	a.serviceAckWaits = slices.Delete(a.serviceAckWaits, 0, 1)

	if a.logJoinWaitsAhead > 0 {
		a.logJoinWaitsAhead--
	}
}

// retryPendingJoinLog offers a stored retriable JoinLog publish.
//
// DoWork runs this after the election or steady branch. PrepareForNewLeadership
// clears pending first on a new election, so a superseded unpublished JoinLog
// does not reach services.
//
// Behaviour: a retriable outcome keeps the same pending fields. Does not
// allocate a new copy.
//
// Concurrency: invoker-only.
//
// Returns 1 on a successful publish, else 0.
func (a *Agent) retryPendingJoinLog() int {
	if a.pendingJoinLog == nil {
		return 0
	}
	return a.publishJoinLog(a.pendingJoinLog)
}

// publishOrQueueJoinLog publishes JoinLog or stores a pending retry.
//
// Behaviour: copies fields onto the heap, then offers. The caller may reuse the
// LogChannel slice after the call.
//
// Concurrency: invoker-only.
func (a *Agent) publishOrQueueJoinLog(fields codecs.JoinLogFields) int {
	return a.publishJoinLog(copyJoinLogFields(fields))
}

// publishJoinLog offers fields and applies the outcome to waits and pending.
//
// Behaviour: a publish under a marked serviceAckFailure does not queue a wait,
// because waits would never drain.
//
// Concurrency: call from the goroutine that runs [Agent.DoWork]. Not safe from
// other goroutines.
//
// Ownership: on a retriable outcome the agent stores fields as pendingJoinLog.
// The caller must not reuse the pointer after the call.
//
// Returns 1 on a successful publish, else 0.
func (a *Agent) publishJoinLog(fields *codecs.JoinLogFields) int {
	if a.serviceProxy == nil {
		return 0
	}
	pos := a.serviceProxy.PublishJoinLog(*fields)
	if pos > 0 {
		if a.serviceAckFailure == nil {
			a.serviceAckWaits = append(a.serviceAckWaits, fields.LogPosition)
		}
		a.pendingJoinLog = nil
		a.markLogJoinPublished()
		return 1
	}
	if pos.IsRetriable() {
		a.pendingJoinLog = fields
		return 0
	}

	a.pendingJoinLog = nil
	if a.logJoinWaitsAhead == logJoinUnpublished {
		a.logJoinWaitsAhead = 0
	}

	a.markServicePublishFailure(pos)
	return 0
}

// publishTrackedJoinLog makes fields the tracked JoinLog, then publishes or
// queues it. The tracking comes first because [Agent.markLogJoinPublished]
// reads it.
func (a *Agent) publishTrackedJoinLog(fields codecs.JoinLogFields, isFollower bool) {
	if a.serviceProxy == nil {
		return
	}

	a.logJoinWaitsAhead = logJoinUnpublished
	a.followerJoinTracked = isFollower
	a.publishOrQueueJoinLog(fields)
}

// publishLeaderJoinLog publishes or queues the leader JoinLog as the tracked
// JoinLog. A nil service proxy clears the tracking, because a stale count would
// hold the leader with no ack to release it.
//
// Non-IPC log channels get the spy prefix so services subscribe without
// competing as receivers on the leader publication.
func (a *Agent) publishLeaderJoinLog(
	logPosition int64,
	logSessionID int32,
	isStartup bool,
) {
	if a.serviceProxy == nil {
		a.logJoinWaitsAhead = 0
		return
	}

	a.publishTrackedJoinLog(codecs.JoinLogFields{
		LogPosition:    logPosition,
		MaxLogPosition: math.MaxInt64,
		MemberID:       a.thisMemberID,
		LogSessionID:   logSessionID,
		LogStreamID:    a.localLogStreamID,
		IsStartup:      booleanTypeFromBool(isStartup),
		Role:           RoleLeader.Code(),
		IsStandby:      clusterwire.BooleanType_FALSE,
		LogChannel:     []byte(spyPrefixLogChannel(a.localLogChannel)),
	}, false)
}

// publishFollowerJoinLog builds follower JoinLog fields and publishes or queues.
//
// Uses params channel unchanged (no spy prefix).
func (a *Agent) publishFollowerJoinLog(params FollowerLogJoinParams) {
	a.publishTrackedJoinLog(codecs.JoinLogFields{
		LogPosition:    params.LogJoinPosition,
		MaxLogPosition: math.MaxInt64,
		MemberID:       a.thisMemberID,
		LogSessionID:   params.LogSessionID,
		LogStreamID:    params.LogStreamID,
		IsStartup:      booleanTypeFromBool(params.IsLeaderStartup),
		Role:           RoleFollower.Code(),
		IsStandby:      clusterwire.BooleanType_FALSE,
		LogChannel:     []byte(params.LogChannel),
	}, true)
}

// spyPrefixLogChannel returns channel unchanged for IPC media, else with the
// spy prefix applied.
func spyPrefixLogChannel(channel string) string {
	if isIPCChannel(channel) {
		return channel
	}
	return spyChannelPrefix + channel
}

// isIPCChannel reports whether channel uses IPC media (exact or with query).
func isIPCChannel(channel string) bool {
	media, _, _ := strings.Cut(channel, "?")
	return media == ipcChannelMedia
}

// booleanTypeFromBool maps a Go bool to the wire BooleanType.
func booleanTypeFromBool(v bool) clusterwire.BooleanType {
	if v {
		return clusterwire.BooleanType_TRUE
	}
	return clusterwire.BooleanType_FALSE
}

// copyJoinLogFields returns a heap copy of fields. Clones LogChannel bytes.
func copyJoinLogFields(fields codecs.JoinLogFields) *codecs.JoinLogFields {
	copied := fields
	copied.LogChannel = bytes.Clone(fields.LogChannel)
	return &copied
}

// pollServiceControl drains one batch of service control frames.
//
// Nil serviceIngress returns 0.
func (a *Agent) pollServiceControl() int {
	if a.serviceIngress == nil {
		return 0
	}
	return a.serviceIngress.Poll(
		defaultServiceControlFragmentLimit,
		a.serviceIngressHandler,
	)
}

// handleServiceControlFragment routes one service control frame.
//
// ServiceAck offers onto the tracker. ScheduleTimer and CancelTimer update the
// local timer wheel. CloseSession marks the session closing. Unknown templates
// and undecodable bytes skip without error.
func (a *Agent) handleServiceControlFragment(buf []byte, offset int) {
	templateID, ok := consensusMessageTemplateID(buf, offset)
	if !ok {
		return
	}
	switch templateID {
	case clusterwire.ServiceAckSbeTemplateID:
		if fields, ok := codecs.TryDecodeServiceAckAt(buf, offset); ok {
			a.handleServiceAck(fields)
		}
	case clusterwire.ScheduleTimerSbeTemplateID:
		if fields, ok := codecs.TryDecodeScheduleTimerAt(buf, offset); ok {
			a.handleScheduleTimer(fields)
		}
	case clusterwire.CancelTimerSbeTemplateID:
		if fields, ok := codecs.TryDecodeCancelTimerAt(buf, offset); ok {
			a.handleCancelTimer(fields)
		}
	case clusterwire.CloseSessionSbeTemplateID:
		if fields, ok := codecs.TryDecodeCloseSessionAt(buf, offset); ok {
			a.handleServiceCloseSession(fields)
		}
	}
}

// handleServiceAck offers one decoded ServiceAck, then runs the receive-time
// sequence check.
func (a *Agent) handleServiceAck(fields codecs.ServiceAckFields) {
	if a.dropAbandonedSnapshotAck(fields.ServiceID, fields.LogPosition) {
		a.serviceAcks.noteDropped(fields.ServiceID, fields.AckID)
		return
	}
	if !a.serviceAcks.offer(fields.ServiceID, serviceAck{
		ackID:       fields.AckID,
		logPosition: fields.LogPosition,
		relevantID:  fields.RelevantID,
	}) {
		return
	}
	if err := a.serviceAcks.afterOfferSequenceError(); err != nil {
		a.markServiceAckFailure(err)
	}
}

func (a *Agent) markServiceAckFailure(cause error) {
	if a.serviceAckFailure != nil {
		return
	}
	a.serviceAckFailure = cause
	a.failMember(cause)
}

// handleServiceCloseSession marks one session closing with SERVICE_ACTION.
//
// Behaviour: marks on every role, during an election too, without
// canAppendLog. The leader sweep appends the SessionCloseEvent. A follower
// keeps the mark until the committed SessionCloseEvent removes the session or
// the member leads. Unknown and pre-open ids change nothing.
//
// Concurrency: invoker-only.
func (a *Agent) handleServiceCloseSession(fields codecs.CloseSessionFields) {
	a.sessions.markClosing(fields.ClusterSessionID, clusterwire.CloseReason_SERVICE_ACTION)
}
