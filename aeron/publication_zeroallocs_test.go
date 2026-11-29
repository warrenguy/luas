package aeron_test

import (
	"testing"

	"github.com/warrenguy/luas/aeron"
	"github.com/warrenguy/luas/aeron/logbuffer"
	"github.com/warrenguy/luas/internal/testutil"
)

var (
	testOfferPayload = [64]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	pubSink          aeron.OfferResult
	pubValueSink     int64

	// testFragmentedOfferPayload spans two frames at the fixture MTU.
	testFragmentedOfferPayload = [2048]byte{1, 2, 3, 4, 5, 6, 7, 8}
)

func testReservedValueSupplier(frame []byte) int64 {
	return int64(len(frame))
}

func setupZeroAllocPublication() *aeron.Publication {
	pub := aeron.NewTestPublicationWithoutTBForRapid(
		aeron.DefaultTestPublicationLogConfig(),
		int64(1)<<62,
	)
	pubSink = pub.Offer(testOfferPayload[:])
	return pub
}

func TestPublication_Offer_ZeroAllocs(t *testing.T) {
	cases := []struct {
		name  string
		setup func() *aeron.Publication
		fn    func(pub *aeron.Publication)
	}{
		{
			name:  "Offer_SmallFixedPayload",
			setup: setupZeroAllocPublication,
			fn: func(pub *aeron.Publication) {
				pubSink = aeron.OfferRetryForTest(pub, testOfferPayload[:])
			},
		},
		{
			name:  "OfferWithOffset",
			setup: setupZeroAllocPublication,
			fn: func(pub *aeron.Publication) {
				pubSink = aeron.OfferWithOffsetRetryForTest(pub, testOfferPayload[:], 0, 64)
			},
		},
		{
			name:  "OfferWithReservedValue",
			setup: setupZeroAllocPublication,
			fn: func(pub *aeron.Publication) {
				pubSink = aeron.RetryOnAdminActionForTest(func() aeron.OfferResult {
					return pub.OfferWithReservedValue(
						testOfferPayload[:],
						0,
						len(testOfferPayload),
						testReservedValueSupplier,
					)
				})
			},
		},
		{
			name:  "OfferVector",
			setup: setupZeroAllocPublication,
			fn: func(pub *aeron.Publication) {
				// payload is a stack copy. The row fails if a part escapes.
				payload := testOfferPayload
				parts := [2][]byte{payload[:8], payload[8:]}
				pubSink = aeron.RetryOnAdminActionForTest(func() aeron.OfferResult {
					return pub.OfferVector(parts[:], nil)
				})
			},
		},
		{
			name:  "OfferVector_fragmented",
			setup: setupZeroAllocPublication,
			fn: func(pub *aeron.Publication) {
				parts := [3][]byte{
					testFragmentedOfferPayload[:8],
					testFragmentedOfferPayload[8:1400],
					testFragmentedOfferPayload[1400:],
				}
				pubSink = aeron.RetryOnAdminActionForTest(func() aeron.OfferResult {
					return pub.OfferVector(parts[:], testReservedValueSupplier)
				})
			},
		},
		{
			name:  "TryClaim_Commit",
			setup: setupZeroAllocPublication,
			fn: func(pub *aeron.Publication) {
				termIndex, frameOffset, position, err := aeron.TryClaimRetryForTest(pub, 64)
				if err != nil || position <= 0 {
					panic("tryClaim failed")
				}
				termBuf := aeron.PublicationTermBufferForTest(pub, termIndex)
				termBuf.PutBytes(frameOffset+logbuffer.OffsetFramePayload, testOfferPayload[:])
				if err := pub.Commit(termIndex, frameOffset); err != nil {
					panic(err)
				}
			},
		},
		{
			name:  "TryClaim_Abort",
			setup: setupZeroAllocPublication,
			fn: func(pub *aeron.Publication) {
				termIndex, frameOffset, position, err := aeron.TryClaimRetryForTest(pub, 64)
				if err != nil || position <= 0 {
					panic("tryClaim failed")
				}
				if err := pub.Abort(termIndex, frameOffset); err != nil {
					panic(err)
				}
			},
		},
		{
			name:  "Position",
			setup: setupZeroAllocPublication,
			fn: func(pub *aeron.Publication) {
				pubValueSink = pub.Position()
			},
		},
		{
			name:  "IsConnected",
			setup: setupZeroAllocPublication,
			fn: func(pub *aeron.Publication) {
				if pub.IsConnected() {
					pubValueSink = 1
				}
			},
		},
		{
			name:  "PositionLimit",
			setup: setupZeroAllocPublication,
			fn: func(pub *aeron.Publication) {
				pubValueSink = pub.PositionLimit()
			},
		},
		{
			name:  "AvailableWindow",
			setup: setupZeroAllocPublication,
			fn: func(pub *aeron.Publication) {
				pubValueSink = pub.AvailableWindow()
			},
		},
		{
			name:  "ChannelStatus",
			setup: setupZeroAllocPublication,
			fn: func(pub *aeron.Publication) {
				status, err := pub.ChannelStatus()
				if err != nil {
					panic(err)
				}
				pubValueSink = status
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pub := tc.setup()
			testutil.AssertZeroAllocs(t, tc.name, 1000, func() {
				tc.fn(pub)
			})
		})
	}
}
