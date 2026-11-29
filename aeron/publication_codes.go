package aeron

import (
	"strconv"

	"github.com/warrenguy/luas/aeron/logbuffer"
	"github.com/warrenguy/luas/atomicbuffer"
)

// Publication return codes -1 to -5 mirror Aeron Java Publication.
// UnsupportedMessageLength matches the C client AERON_PUBLICATION_ERROR.
//
//   - Values > 0: new stream position after a successful Offer or TryClaim.
//   - NotConnected (-1): no subscriber; retry with idle strategy.
//   - BackPressured (-2): at or past publication limit; retry when subscribers advance.
//   - AdminAction (-3): rotation or metadata catch-up in flight; retry immediately.
//   - Closed (-4): publication closed, or an auxiliary read failed (counter/metadata).
//     PositionLimit returns Closed on close; publicationCounterValueError can force
//     Closed on cold accessors (test hook).
//     AvailableWindow propagates negative codes from PositionLimit and Position.
//     Position maps internal read failures to Closed because it returns int64 only.
//   - MaxPositionExceeded (-5): stream position exhausted. Close the publication and
//     add a new one.
//   - UnsupportedMessageLength (-6): Offer length exceeds both MaxPayloadLength and
//     MaxMessageLength. Do not retry. Java throws IllegalArgumentException here.
//     TryClaim returns a Go error instead.
//
// Offer and TryClaim read the bound publication-limit CNC slot directly after bind.
// PositionLimit reads the same bound slot without per-call CounterValue validation.
// ChannelStatus calls CountersReader.CounterValue on each read.
//
// publicationCounterValueError test hook can fail those cold accessors; hot publish
// ignores it.
const (
	NotConnected             OfferResult = -1
	BackPressured            OfferResult = -2
	AdminAction              OfferResult = -3
	Closed                   OfferResult = -4
	MaxPositionExceeded      OfferResult = -5
	UnsupportedMessageLength OfferResult = -6
)

// OfferResult is the result of an Offer or a TryClaim. A value above zero is
// the new stream position. Zero and the negative codes report a failed
// attempt.
type OfferResult int64

var offerResultNames = map[OfferResult]string{
	NotConnected:             "NotConnected",
	BackPressured:            "BackPressured",
	AdminAction:              "AdminAction",
	Closed:                   "Closed",
	MaxPositionExceeded:      "MaxPositionExceeded",
	UnsupportedMessageLength: "UnsupportedMessageLength",
}

// String returns the constant name for a known code, the decimal for zero and
// for a position, and "Unknown(n)" for any other negative value.
func (r OfferResult) String() string {
	if r >= 0 {
		return strconv.FormatInt(int64(r), 10)
	}

	if name, ok := offerResultNames[r]; ok {
		return name
	}

	return "Unknown(" + strconv.FormatInt(int64(r), 10) + ")"
}

// Position returns the stream position and true when r is above zero.
// Otherwise it returns the value of r and false.
func (r OfferResult) Position() (int64, bool) {
	return int64(r), r > 0
}

// IsBusy reports whether r is BackPressured or AdminAction. Flow control or a
// term rotation refused the offer. A later offer can succeed without a
// connection change. NotConnected is not busy. Session recovery can return it
// after a busy code, so cluster ingress and archive control loops stop on it.
func (r OfferResult) IsBusy() bool {
	return r == BackPressured || r == AdminAction
}

// IsRetriable reports whether r is busy or NotConnected. The publication stays
// usable, so a later offer of the same message can succeed. A transport offer
// loop uses it to wait for a first subscriber.
func (r OfferResult) IsRetriable() bool {
	return r.IsBusy() || r == NotConnected
}

func backPressureStatusForLog(
	meta atomicbuffer.AtomicBuffer,
	maxPossiblePosition int64,
	position int64,
	requiredSpan int64,
) OfferResult {
	if position+requiredSpan >= maxPossiblePosition {
		return MaxPositionExceeded
	}
	if logbuffer.IsConnectedVolatile(meta) != 0 {
		return BackPressured
	}
	return NotConnected
}

func backPressureStatus(
	pub *Publication,
	position int64,
	messageLength int64,
) OfferResult {
	requiredSpan := int64(logbuffer.AlignFragmentChunkLength(int(messageLength)))
	return backPressureStatusForLog(pub.meta, pub.maxPossiblePosition, position, requiredSpan)
}
