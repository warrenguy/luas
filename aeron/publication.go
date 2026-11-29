package aeron

import (
	"fmt"
	"sync/atomic"

	"github.com/warrenguy/luas/aeron/cnc"
	"github.com/warrenguy/luas/aeron/conductor"
	"github.com/warrenguy/luas/aeron/logbuffer"
	"github.com/warrenguy/luas/atomicbuffer"
)

// Publication is a concurrent IPC publisher over a driver-mapped log buffer.
//
// Offer, OfferWithOffset, OfferWithReservedValue, OfferVector,
// TryClaim, Commit, Abort, and read accessors are safe for concurrent use.
// Close is idempotent but must not be invoked concurrently from multiple
// goroutines.
//
// Close tears down this registration via the bound conductor when present.
type Publication struct {
	registrationID         int64
	originalRegistrationID int64
	sessionID              int32
	streamID               int32
	channel                string

	log                 *logbuffer.MappedLogBuffer
	meta                atomicbuffer.AtomicBuffer
	termBuffers         [logbuffer.PartitionCount]atomicbuffer.AtomicBuffer
	termBufferLength    int
	positionBitsToShift int

	// activeTermCount and tailCounters address fields in meta. The constructor
	// takes them through bounds-checked Int32Pointer and Int64Pointer calls,
	// so the offer path loads through them with no bounds check.
	//
	// The offer path reads activeTermCount with a sync/atomic load and no
	// AcquireFence, like Java getIntVolatile. The fence is not needed:
	//   - The limit read before it, publicationLimit.Get, is a load-acquire,
	//     so it stays ordered before the term count load.
	//   - The term count load is a load-acquire too, so it stays ordered
	//     before the tail load and the FAA.
	//
	// A load-acquire is MOVL on amd64 and an inlined LDARW on arm64.
	activeTermCount *int32
	tailCounters    [logbuffer.PartitionCount]*int64

	initialTermID       int32
	maxPayloadLength    int
	maxMessageLength    int
	maxPossiblePosition int64
	headerWriter        logbuffer.HeaderWriter

	counters               *cnc.CountersReader
	publicationLimit       cnc.CounterSlot
	channelStatusCounterID int32

	closed    atomic.Uint32
	conductor *conductor.Conductor
	client    *Client
}

// ChannelEndpointStatusActive mirrors Java ChannelEndpointStatus.ACTIVE.
const ChannelEndpointStatusActive = cnc.ChannelEndpointStatusActive

// ChannelEndpointStatusNoIDAllocated mirrors Java
// ChannelEndpointStatus.NO_ID_ALLOCATED.
const ChannelEndpointStatusNoIDAllocated = cnc.ChannelEndpointStatusNoIDAllocated

// RegistrationID returns the correlation id of the add command for this
// publication. Each add gets its own id, even when several adds share one
// driver publication. See OriginalRegistrationID.
//
// Client.Publication looks the publication up by this id. Close sends this
// id to the driver.
func (pub *Publication) RegistrationID() int64 {
	return pub.registrationID
}

// OriginalRegistrationID returns the registration id of the driver
// publication. Matches Java Publication.originalRegistrationId.
//
// Behaviour:
//   - The driver gives a new driver publication the correlation id of the
//     add that created it. For that add, OriginalRegistrationID equals
//     RegistrationID. See IsOriginal.
//   - A later add that joins a live driver publication returns that
//     publication's id. The creating add may belong to another client.
//   - After every add closes, the next add creates a new driver publication
//     with a new id.
//   - The driver labels the publication limit counter with this id.
func (pub *Publication) OriginalRegistrationID() int64 {
	return pub.originalRegistrationID
}

// IsOriginal reports whether this add created the driver publication.
// Matches Java Publication.isOriginal.
//
// Returns true when OriginalRegistrationID equals RegistrationID.
func (pub *Publication) IsOriginal() bool {
	return pub.originalRegistrationID == pub.registrationID
}

// Channel returns the channel string passed to the add, not the driver
// canonical form.
func (pub *Publication) Channel() string {
	return pub.channel
}

// InitialTermID returns the initial term id from the log metadata.
func (pub *Publication) InitialTermID() int32 {
	return pub.initialTermID
}

// TermBufferLength returns the length of one term buffer of the log.
func (pub *Publication) TermBufferLength() int32 {
	//nolint:gosec // G115: CheckTermLength bounds the term length
	return int32(pub.termBufferLength)
}

// PositionBitsToShift returns the shift from a term count to a stream
// position.
func (pub *Publication) PositionBitsToShift() int {
	return pub.positionBitsToShift
}

// MaxPossiblePosition returns the term buffer length times 2^31.
func (pub *Publication) MaxPossiblePosition() int64 {
	return pub.maxPossiblePosition
}

func (pub *Publication) SessionID() int32 {
	return pub.sessionID
}

func (pub *Publication) StreamID() int32 {
	return pub.streamID
}

// MaxPayloadLength returns the largest payload that fits in one DATA frame
// (publication MTU minus DataHeaderLength).
func (pub *Publication) MaxPayloadLength() int {
	return pub.maxPayloadLength
}

// MaxMessageLength returns the largest message Offer fragments. Offer returns
// UnsupportedMessageLength for a longer message that does not fit one frame.
func (pub *Publication) MaxMessageLength() int {
	return pub.maxMessageLength
}

// Offer publishes buffer as one message. A payload above maxPayloadLength
// splits into fragments, up to maxMessageLength.
//
// Returns the new stream position (>0) or a negative [OfferResult] code.
func (pub *Publication) Offer(buffer []byte) OfferResult {
	return pub.OfferWithOffset(buffer, 0, len(buffer))
}

// OfferWithOffset publishes buffer[offset:offset+length] as one message. It
// is OfferWithReservedValue with a nil supplier.
//
// A length up to maxPayloadLength takes one DATA frame. A longer length up to
// maxMessageLength splits into BEGIN, middle, and END fragments. Any other
// length returns UnsupportedMessageLength without a limit read.
//
// Panics on a negative length or out-of-range bounds, as Java throws
// IllegalArgumentException.
func (pub *Publication) OfferWithOffset(buffer []byte, offset, length int) OfferResult {
	// The unfragmented success path does not call a helper. It repeats the
	// offerMessage reservation. A change to one must change the other.
	//
	// Volatile read order: limit, active term count, partition raw tail, as in
	// Java ConcurrentPublication. The tail read and the FAA stay in one
	// function. A yield between them lets a rotation reserve on the wrong
	// partition.
	if pub.IsClosed() {
		return Closed
	}

	// The unsigned compares reject negative values too. The panic stays in this
	// function, so the compiler can drop the payload slice checks below.
	if uint(offset) > uint(len(buffer)) || uint(length) > uint(len(buffer[offset:])) {
		panic(invalidOfferSliceMessage(offset, length, len(buffer)))
	}

	if length > pub.maxPayloadLength {
		if length > pub.maxMessageLength {
			return UnsupportedMessageLength
		}
		parts := [1][]byte{buffer[offset:][:length]}
		payload := newOfferPayload(parts[:])
		return pub.appendFragmentedMessage(&payload, nil)
	}

	limit := pub.publicationLimit.Get()

	alignedLength := logbuffer.AlignFragmentChunkLength(length)
	termLength := pub.termBufferLength

	termCount := atomic.LoadInt32(pub.activeTermCount)
	termIndex := logbuffer.IndexByTermCount(termCount)
	tailCounter := pub.tailCounters[termIndex]

	rawTail := atomic.LoadInt64(tailCounter)
	termID := logbuffer.TermID(rawTail)
	termOffset := int(logbuffer.TermOffset(rawTail, termLength))

	if termCount != logbuffer.ComputeTermCount(termID, pub.initialTermID) {
		return AdminAction
	}

	position := logbuffer.ComputePosition(
		termID,
		termOffset,
		pub.positionBitsToShift,
		pub.initialTermID,
	)
	if position >= limit {
		return backPressureStatus(pub, position, int64(length))
	}
	if position+int64(alignedLength) >= pub.maxPossiblePosition {
		return MaxPositionExceeded
	}

	rawTail = atomic.AddInt64(tailCounter, int64(alignedLength)) - int64(alignedLength)
	termID = logbuffer.TermID(rawTail)
	termOffset = int(logbuffer.TermOffset(rawTail, termLength))

	resultingOffset := termOffset + alignedLength
	position = logbuffer.ComputePosition(
		termID,
		resultingOffset,
		pub.positionBitsToShift,
		pub.initialTermID,
	)
	if resultingOffset > termLength {
		return pub.handleEndOfLog(
			pub.termBuffers[termIndex],
			termLength,
			termID,
			termOffset,
			position,
		)
	}

	// One slice check covers every header and payload store below.
	termBuf := pub.termBuffers[termIndex].Bytes()
	payload := buffer[offset:][:length]
	frame := termBuf[termOffset : termOffset+logbuffer.DataHeaderLength+len(payload)]

	frameLength := dataFrameLength(length)
	pub.headerWriter.WriteHeader(frame, termOffset, frameLength, termID)
	copy(frame[logbuffer.DataHeaderLength:], payload)
	atomicbuffer.Wrap(frame).PutInt32Release(logbuffer.OffsetFrameLength, frameLength)

	return OfferResult(position)
}

// OfferWithReservedValue publishes length bytes from
// buffer[offset:offset+length]. A non-nil supplier sets the reserved value of
// each DATA frame. Matches Java Publication.offer with a
// ReservedValueSupplier.
//
// Behaviour:
//   - A closed publication returns Closed and does not call the supplier.
//   - Negative length or invalid offset/length bounds panic (Java
//     IllegalArgumentException).
//   - Frames, length rule and return codes match OfferWithOffset.
//   - A nil supplier does not write the reserved value field.
func (pub *Publication) OfferWithReservedValue(
	buffer []byte,
	offset int,
	length int,
	supplier ReservedValueSupplier,
) OfferResult {
	// The unsigned compares reject negative values too. A closed publication
	// returns Closed before the bounds panic. offerMessage runs the closed
	// check once the bounds pass.
	if uint(offset) > uint(len(buffer)) || uint(length) > uint(len(buffer[offset:])) {
		if pub.IsClosed() {
			return Closed
		}
		panic(invalidOfferSliceMessage(offset, length, len(buffer)))
	}

	parts := [1][]byte{buffer[offset:][:length]}
	payload := newOfferPayload(parts[:])
	return pub.offerMessage(&payload, supplier)
}

// OfferVector publishes the concatenation of vectors as one message. Matches
// Java Publication.offer with a DirectBufferVector array.
//
// Behaviour:
//   - A closed publication returns Closed and does not call the supplier.
//   - Nil and empty entries do not add bytes. A nil or empty vectors slice
//     offers an empty message.
//   - Frames, length rule and return codes match OfferWithOffset of the
//     concatenated payload.
//   - A non-nil supplier sets the reserved value of each DATA frame. See
//     ReservedValueSupplier.
//
// OfferVector does not retain vectors. A caller may pass a slice of a stack
// array.
func (pub *Publication) OfferVector(
	vectors [][]byte,
	supplier ReservedValueSupplier,
) OfferResult {
	payload := newOfferPayload(vectors)
	return pub.offerMessage(&payload, supplier)
}

// offerMessage publishes payload for OfferWithReservedValue and
// OfferVector. A closed publication returns Closed and does not call the
// supplier.
func (pub *Publication) offerMessage(
	payload *offerPayload,
	supplier ReservedValueSupplier,
) OfferResult {
	// Repeats the OfferWithOffset reservation and its volatile read order. A
	// change to one must change the other.
	//
	// The unfragmented success path calls only runtime.memmove for a frame
	// that one part fills without a supplier. The remaining frames go
	// through commitOfferFrame.
	if pub.IsClosed() {
		return Closed
	}

	length := payload.length
	if length > pub.maxPayloadLength {
		if length > pub.maxMessageLength {
			return UnsupportedMessageLength
		}
		return pub.appendFragmentedMessage(payload, supplier)
	}

	limit := pub.publicationLimit.Get()

	alignedLength := logbuffer.AlignFragmentChunkLength(length)
	termLength := pub.termBufferLength

	termCount := atomic.LoadInt32(pub.activeTermCount)
	termIndex := logbuffer.IndexByTermCount(termCount)
	tailCounter := pub.tailCounters[termIndex]

	rawTail := atomic.LoadInt64(tailCounter)
	termID := logbuffer.TermID(rawTail)
	termOffset := int(logbuffer.TermOffset(rawTail, termLength))

	if termCount != logbuffer.ComputeTermCount(termID, pub.initialTermID) {
		return AdminAction
	}

	position := logbuffer.ComputePosition(
		termID,
		termOffset,
		pub.positionBitsToShift,
		pub.initialTermID,
	)
	if position >= limit {
		return backPressureStatus(pub, position, int64(length))
	}
	if position+int64(alignedLength) >= pub.maxPossiblePosition {
		return MaxPositionExceeded
	}

	rawTail = atomic.AddInt64(tailCounter, int64(alignedLength)) - int64(alignedLength)
	termID = logbuffer.TermID(rawTail)
	termOffset = int(logbuffer.TermOffset(rawTail, termLength))

	resultingOffset := termOffset + alignedLength
	position = logbuffer.ComputePosition(
		termID,
		resultingOffset,
		pub.positionBitsToShift,
		pub.initialTermID,
	)
	if resultingOffset > termLength {
		return pub.handleEndOfLog(
			pub.termBuffers[termIndex],
			termLength,
			termID,
			termOffset,
			position,
		)
	}

	// One slice check covers every header and payload store below.
	frameLength := dataFrameLength(length)
	frameEnd := termOffset + int(frameLength)
	frame := pub.termBuffers[termIndex].Bytes()[termOffset:frameEnd:frameEnd]

	pub.headerWriter.WriteHeader(frame, termOffset, frameLength, termID)
	body := frame[logbuffer.DataHeaderLength:]
	firstPartFillsFrame := len(body) <= len(payload.first)
	if supplier != nil || !firstPartFillsFrame {
		commitOfferFrame(frame, payload, supplier)
	} else {
		// One part fills the frame without a supplier, so the commit stays
		// inline. The message ends here, so the cursor does not advance.
		copy(body, payload.first)
		atomicbuffer.Wrap(frame).PutInt32Release(logbuffer.OffsetFrameLength, frameLength)
	}

	return OfferResult(position)
}

// TryClaim reserves aligned space for one unfragmented message.
//
// Returns:
//   - err != nil: length is negative or exceeds maxPayloadLength. Do not
//     retry. TryClaim never returns UnsupportedMessageLength.
//   - result > 0: the claim holds. Fill the frame, then call Commit or Abort
//     with the returned termIndex and frameOffset, not the active term.
//   - BackPressured or NotConnected: retry after an idle strategy
//   - AdminAction: retry at once
//   - Closed or MaxPositionExceeded: stop publishing on this handle
func (pub *Publication) TryClaim(
	length int,
) (
	termIndex, frameOffset int,
	result OfferResult,
	err error,
) {
	// Repeats the OfferWithOffset reservation and its read order. A change to
	// one must change the other.
	if pub.IsClosed() {
		return 0, 0, Closed, nil
	}

	// The unsigned compare rejects a negative length too.
	if uint(length) > uint(pub.maxPayloadLength) {
		return 0, 0, 0, invalidClaimLengthError(length, pub.maxPayloadLength)
	}

	limit := pub.publicationLimit.Get()

	alignedLength := logbuffer.AlignFragmentChunkLength(length)
	termLength := pub.termBufferLength
	positionBitsToShift := pub.positionBitsToShift
	initialTermID := pub.initialTermID

	termCount := atomic.LoadInt32(pub.activeTermCount)
	termIndex = logbuffer.IndexByTermCount(termCount)
	tailCounter := pub.tailCounters[termIndex]

	rawTail := atomic.LoadInt64(tailCounter)
	termID := logbuffer.TermID(rawTail)
	termOffset := int(logbuffer.TermOffset(rawTail, termLength))

	if termCount != logbuffer.ComputeTermCount(termID, initialTermID) {
		return 0, 0, AdminAction, nil
	}

	position := logbuffer.ComputePosition(
		termID,
		termOffset,
		positionBitsToShift,
		initialTermID,
	)
	if position >= limit {
		return 0, 0, backPressureStatus(pub, position, int64(length)), nil
	}
	if position+int64(alignedLength) >= pub.maxPossiblePosition {
		return 0, 0, MaxPositionExceeded, nil
	}

	rawTail = atomic.AddInt64(tailCounter, int64(alignedLength)) - int64(alignedLength)
	termID = logbuffer.TermID(rawTail)
	termOffset = int(logbuffer.TermOffset(rawTail, termLength))

	resultingOffset := termOffset + alignedLength
	position = logbuffer.ComputePosition(
		termID,
		resultingOffset,
		positionBitsToShift,
		initialTermID,
	)
	if resultingOffset > termLength {
		status := pub.handleEndOfLog(
			pub.termBuffers[termIndex],
			termLength,
			termID,
			termOffset,
			position,
		)
		return 0, 0, status, nil
	}

	termBuf := pub.termBuffers[termIndex].Bytes()
	frame := termBuf[termOffset : termOffset+logbuffer.DataHeaderLength]
	pub.headerWriter.WriteHeader(frame, termOffset, dataFrameLength(length), termID)

	return termIndex, termOffset, OfferResult(position), nil
}

// Commit publishes an in-flight claim on the termIndex partition from TryClaim.
func (pub *Publication) Commit(termIndex, frameOffset int) error {
	if pub.IsClosed() {
		return errPublicationClosed
	}

	frame, ok := claimFrame(&pub.termBuffers, termIndex, frameOffset)
	if !ok {
		return claimFrameError(termIndex, frameOffset)
	}
	header := atomicbuffer.Wrap(frame[:logbuffer.DataHeaderLength])

	frameLength := header.GetInt32Volatile(logbuffer.OffsetFrameLength)
	if frameLength >= 0 {
		return errClaimNotInFlight
	}
	header.PutInt32Release(logbuffer.OffsetFrameLength, -frameLength)
	return nil
}

// Abort retypes an in-flight claim as PAD on the termIndex partition from TryClaim.
func (pub *Publication) Abort(termIndex, frameOffset int) error {
	if pub.IsClosed() {
		return errPublicationClosed
	}

	frame, ok := claimFrame(&pub.termBuffers, termIndex, frameOffset)
	if !ok {
		return claimFrameError(termIndex, frameOffset)
	}
	header := atomicbuffer.Wrap(frame[:logbuffer.DataHeaderLength])

	frameLength := header.GetInt32Volatile(logbuffer.OffsetFrameLength)
	if frameLength >= 0 {
		return errClaimNotInFlight
	}
	logbuffer.PutFrameType(header, 0, logbuffer.HdrTypePad)
	header.PutInt32Release(logbuffer.OffsetFrameLength, -frameLength)
	return nil
}

// TermBuffer returns the log partition term buffer for in-flight TryClaim writes.
//
// termIndex is the partition index returned by TryClaim.
//
// Valid only until Commit or Abort finalizes the claim on that partition.
//
// Panics when termIndex is out of range.
func (pub *Publication) TermBuffer(termIndex int) atomicbuffer.AtomicBuffer {
	return pub.termBuffers[termIndex]
}

// Position returns the publisher stream position or Closed (-4) when closed.
//
// RawTailVolatile drives the read. Its error path is unreachable after valid
// construction because partition index is always in range; the branch maps to
// Closed for defensive parity with other auxiliary int64 accessors.
func (pub *Publication) Position() int64 {
	if pub.IsClosed() {
		return int64(Closed)
	}

	rawTail, err := logbuffer.RawTailVolatile(pub.meta)
	if err != nil {
		return int64(Closed)
	}

	termID := logbuffer.TermID(rawTail)
	termOffset := int(logbuffer.TermOffset(rawTail, pub.termBufferLength))
	return logbuffer.ComputePosition(
		termID,
		termOffset,
		pub.positionBitsToShift,
		pub.initialTermID,
	)
}

// PositionLimit returns the publication-limit counter or Closed (-4).
func (pub *Publication) PositionLimit() int64 {
	if pub.IsClosed() {
		return int64(Closed)
	}

	if err := publicationCounterValueError(pub, pub.publicationLimit.CounterID()); err != nil {
		return int64(Closed)
	}
	return pub.publicationLimit.Get()
}

// IsConnected reports the log metadata is-connected flag (not channel-status counter).
func (pub *Publication) IsConnected() bool {
	return !pub.IsClosed() && logbuffer.IsConnectedVolatile(pub.meta) != 0
}

// ChannelStatus reads the driver channel-status counter. An IPC publication
// has no counter and reports ChannelEndpointStatusActive. A closed
// publication returns ChannelEndpointStatusNoIDAllocated and an error. Use
// the status only when the error is nil.
func (pub *Publication) ChannelStatus() (int64, error) {
	if pub.IsClosed() {
		return ChannelEndpointStatusNoIDAllocated, errPublicationClosed
	}
	if pub.channelStatusCounterID == cnc.NullCounterID {
		return ChannelEndpointStatusActive, nil
	}
	return pub.counterValue(pub.channelStatusCounterID)
}

// LocalSocketAddresses returns the bound local addresses of the send
// endpoint. Matches Java Publication.localSocketAddresses.
//
// Returns:
//   - One entry per active LOCAL_SOCKADDR counter linked to the channel
//     status counter, in counter id order, as ip:port or [ip6]:port.
//   - nil for an IPC publication or a closed publication.
//   - nil when ChannelStatus is not ChannelEndpointStatusActive.
//
// Concurrency: call only before Client.Close starts. Client.Close unmaps the
// CnC file that holds the counters.
func (pub *Publication) LocalSocketAddresses() []string {
	if pub.channelStatusCounterID == cnc.NullCounterID {
		return nil
	}
	status, err := pub.ChannelStatus()
	if err != nil {
		return nil
	}
	return pub.counters.FindLocalSocketAddresses(status, pub.channelStatusCounterID)
}

func (pub *Publication) counterValue(counterID int32) (int64, error) {
	if err := publicationCounterValueError(pub, counterID); err != nil {
		return 0, err
	}
	return pub.counters.CounterValue(counterID)
}

// AvailableWindow returns positionLimit - position, or a negative status code.
func (pub *Publication) AvailableWindow() int64 {
	if pub.IsClosed() {
		return int64(Closed)
	}

	positionLimit := pub.PositionLimit()
	if positionLimit < 0 {
		return positionLimit
	}

	position := pub.Position()
	if position < 0 {
		return position
	}
	return positionLimit - position
}

// Close tears down this registration via the bound conductor.
//
// Idempotent: repeated calls return nil. Concurrent Close from multiple
// goroutines is unsupported. After close, Offer and TryClaim return Closed.
func (pub *Publication) Close() error {
	if pub.IsClosed() {
		return nil
	}
	if pub.conductor == nil {
		return pub.markClosed()
	}
	return pub.conductor.ClosePublication(pub)
}

func (pub *Publication) IsClosed() bool {
	return pub.closed.Load() != 0
}

func (pub *Publication) markClosed() error {
	pub.closed.Store(1)
	return nil
}

// invalidOfferSliceMessage returns the panic message for the first invalid
// offer argument. OfferWithOffset and OfferWithReservedValue call it only
// after their bounds compare fails, so one of the checks below always holds.
func invalidOfferSliceMessage(offset, length, bufferLength int) string {
	if length < 0 {
		return fmt.Sprintf("aeron: invalid message length=%d", length)
	}
	if offset < 0 {
		return fmt.Sprintf("aeron: invalid offer offset=%d", offset)
	}
	if offset > bufferLength {
		return fmt.Sprintf("aeron: invalid offer offset=%d buffer=%d", offset, bufferLength)
	}
	return fmt.Sprintf(
		"aeron: invalid offer offset=%d length=%d buffer=%d",
		offset,
		length,
		bufferLength,
	)
}

// invalidClaimLengthError returns the TryClaim error for a length outside
// [0, maxPayloadLength].
func invalidClaimLengthError(length, maxPayloadLength int) error {
	if length < 0 {
		return fmt.Errorf("aeron: invalid message length=%d", length)
	}
	return fmt.Errorf(
		"aeron: claim length %d exceeds maxPayloadLength=%d",
		length,
		maxPayloadLength,
	)
}

func invalidTermIndexError(termIndex int) error {
	return fmt.Errorf("aeron: invalid term index %d", termIndex)
}

func invalidFrameOffsetError(frameOffset int) error {
	return fmt.Errorf("aeron: invalid frame offset %d", frameOffset)
}

// runOfferPrelude gates a fragmented offer as Java ConcurrentPublication.offer
// does. Back pressure takes messageLength. The max position check takes
// reservationSpan, the framed length.
func (pub *Publication) runOfferPrelude(
	reservationSpan int,
	messageLength int,
) (
	termIndex int,
	tailOffset int,
	status OfferResult,
) {
	limit := pub.publicationLimit.Get()

	termLength := pub.termBufferLength

	termCount := logbuffer.ActiveTermCount(pub.meta)
	termIndex = logbuffer.IndexByTermCount(termCount)
	tailOffset = logbuffer.OffsetTermTailCounter(termIndex)

	rawTail := pub.meta.GetInt64Volatile(tailOffset)
	termID := logbuffer.TermID(rawTail)
	termOffset := int(logbuffer.TermOffset(rawTail, termLength))

	if termCount != logbuffer.ComputeTermCount(termID, pub.initialTermID) {
		return 0, 0, AdminAction
	}

	position := logbuffer.ComputePosition(
		termID,
		termOffset,
		pub.positionBitsToShift,
		pub.initialTermID,
	)
	if position >= limit {
		return 0, 0, backPressureStatus(pub, position, int64(messageLength))
	}
	if position+int64(reservationSpan) >= pub.maxPossiblePosition {
		return 0, 0, MaxPositionExceeded
	}
	return termIndex, tailOffset, 0
}

// reserveFragmentedSpan rechecks the active term after the prelude, then
// reserves span bytes with one fetch-and-add on the partition tail counter.
func (pub *Publication) reserveFragmentedSpan(
	termIndex int,
	tailOffset int,
	span int,
) (
	termOffset int,
	termID int32,
	position int64,
	status OfferResult,
) {
	termCount := logbuffer.ActiveTermCount(pub.meta)
	if logbuffer.IndexByTermCount(termCount) != termIndex {
		return 0, 0, 0, AdminAction
	}
	rawTailVolatile := pub.meta.GetInt64Volatile(tailOffset)
	if logbuffer.ComputeTermCount(logbuffer.TermID(rawTailVolatile), pub.initialTermID) != termCount {
		return 0, 0, 0, AdminAction
	}

	termLength := pub.termBufferLength
	rawTail := pub.meta.GetAndAddInt64(tailOffset, int64(span))
	termID = logbuffer.TermID(rawTail)
	termOffset = int(logbuffer.TermOffset(rawTail, termLength))
	resultingOffset := termOffset + span
	position = logbuffer.ComputePosition(
		termID,
		resultingOffset,
		pub.positionBitsToShift,
		pub.initialTermID,
	)
	if resultingOffset > termLength {
		termBuf := pub.termBuffers[termIndex]
		endStatus := pub.handleEndOfLog(termBuf, termLength, termID, termOffset, position)
		return 0, 0, 0, endStatus
	}
	return termOffset, termID, position, 0
}

func (pub *Publication) appendFragmentedMessage(
	payload *offerPayload,
	supplier ReservedValueSupplier,
) OfferResult {
	// One FAA reserves the full framed span, as in Java
	// ConcurrentPublication.appendFragmentedMessage. The fragment writes do not
	// touch the tail counter again.
	length := payload.length
	framedLength := logbuffer.ComputeFragmentedFrameLength(length, pub.maxPayloadLength)
	termIndex, tailOffset, status := pub.runOfferPrelude(framedLength, length)
	if status != 0 {
		return status
	}

	// The fragment copy does not take a lock. The driver keeps the publication
	// limit within half a term of the slowest consumer, the sender or a
	// subscriber. A consumer stops at the first frame not yet committed. So a
	// writer never wraps back to this partition while this reservation is
	// open. The driver unblocks a frame left open past the publication unblock
	// timeout. A writer that stalls that long loses this guarantee.
	termOffset, termID, position, status := pub.reserveFragmentedSpan(
		termIndex,
		tailOffset,
		framedLength,
	)
	if status != 0 {
		return status
	}
	if trackFragmentedReservationBegin(pub, termID, termOffset) {
		defer trackFragmentedReservationEnd(pub, termID, termOffset)
	}

	termBuf := pub.termBuffers[termIndex]
	frameOffset := termOffset
	remaining := length
	fullChunkAligned := logbuffer.AlignFragmentChunkLength(pub.maxPayloadLength)

	// The FAA already advanced the tail past the full framed span. The loop
	// must fill that span on termBuf.
	for remaining > 0 {
		chunk := nextFragmentChunk(remaining, length, pub.maxPayloadLength, fullChunkAligned)

		trackFragmentedWrite(pub, termID, frameOffset, true)

		writeFragmentChunk(
			pub.headerWriter,
			termBuf,
			termID,
			frameOffset,
			chunk,
			payload,
			supplier,
		)

		trackFragmentedWrite(pub, termID, frameOffset, false)

		frameOffset += chunk.alignedLength
		remaining -= chunk.bytesToWrite
	}

	return OfferResult(position)
}

func (pub *Publication) handleEndOfLog(
	termBuf atomicbuffer.AtomicBuffer,
	termLength int,
	termID int32,
	termOffset int,
	position int64,
) OfferResult {
	if termOffset < termLength {
		// Term-end padding seeds session/stream and default header fields before the
		// PAD type commit; PAD-only writes (as in Abort) would omit them.
		//nolint:gosec // G115: CheckTermLength caps termLength at TermMaxLength, 1<<30
		commitPublicationTermPadding(
			pub.headerWriter,
			termBuf,
			termID,
			termOffset,
			int32(termLength-termOffset),
		)
	}

	if position >= pub.maxPossiblePosition {
		return MaxPositionExceeded
	}

	termCount := logbuffer.ComputeTermCount(termID, pub.initialTermID)
	_ = logbuffer.RotateLog(pub.meta, termCount, termID)
	return AdminAction
}
