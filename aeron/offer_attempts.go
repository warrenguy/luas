package aeron

// SendAttempts is the in-call Offer and TryClaim retry budget (Java SEND_ATTEMPTS).
//
// Counts attempts only. Does not idle-spin. Does not drive Client.DoWork.
// Duty-cycle paths use OfferWithRetry instead.
const SendAttempts = 3

// OfferWithOffsetPublication offers bytes at an explicit offset and length.
type OfferWithOffsetPublication interface {
	OfferWithOffset(buf []byte, offset, length int) OfferResult
}

// OfferAttempts offers every byte of buf. Same as [OfferWithOffsetAttempts] at
// offset 0 with length len(buf).
func OfferAttempts(
	pub OfferWithOffsetPublication,
	buf []byte,
	attempts int,
) OfferResult {
	return OfferWithOffsetAttempts(pub, buf, 0, len(buf), attempts)
}

// OfferWithOffsetAttempts offers buf[offset:offset+length] up to attempts
// times. It retries only while [OfferResult.IsRetriable] holds. It does not
// idle or call Client.DoWork between attempts.
//
// Returns:
//   - the first position or code that is not retriable
//   - the last retriable code once every attempt fails
//   - 0 when attempts <= 0, without an Offer call
func OfferWithOffsetAttempts(
	pub OfferWithOffsetPublication,
	buf []byte,
	offset, length int,
	attempts int,
) OfferResult {
	var result OfferResult

	for range attempts {
		result = pub.OfferWithOffset(buf, offset, length)
		if !result.IsRetriable() {
			return result
		}
	}
	return result
}
