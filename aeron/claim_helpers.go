package aeron

import (
	"github.com/warrenguy/luas/aeron/logbuffer"
)

// ClaimFillCommit claims space for payloadLength bytes, runs fill, and
// commits the claim. It makes up to attempts TryClaim calls in a tight spin.
// It does not idle or call Client.DoWork. A caller that needs pacing runs
// ClaimFillCommit inside its own duty cycle.
//
// fill receives the term buffer, the payload offset, and the claim end
// position. Return false from fill to abort the claim.
//
// Returns true after Commit succeeds. Returns false when:
//   - the receiver is nil, attempts <= 0, or fill is nil
//   - TryClaim returns an error
//   - every attempt returns a retriable code
//   - TryClaim returns a code that is not retriable
//   - fill returns false
//   - Commit fails
//
// After a false fill or a failed Commit, ClaimFillCommit aborts the claim,
// best effort.
//
// Concurrency: call from the one goroutine that writes to ep.
func (ep *ExclusivePublication) ClaimFillCommit(
	payloadLength int,
	attempts int,
	fill func(term []byte, payloadOff int, claimPos int64) bool,
) bool {
	if ep == nil || attempts <= 0 || fill == nil {
		return false
	}
	for range attempts {
		termIndex, frameOffset, result, err := ep.TryClaim(payloadLength)
		if err != nil {
			return false
		}

		claimPosition, ok := result.Position()
		if !ok {
			if !result.IsRetriable() {
				return false
			}
			continue
		}

		termBuf := ep.TermBuffer(termIndex)
		payloadOff := frameOffset + logbuffer.OffsetFramePayload
		if !fill(termBuf.Bytes(), payloadOff, claimPosition) {
			_ = ep.Abort(termIndex, frameOffset)
			return false
		}
		if err := ep.Commit(termIndex, frameOffset); err != nil {
			_ = ep.Abort(termIndex, frameOffset)
			return false
		}
		return true
	}
	return false
}
