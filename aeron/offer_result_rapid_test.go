//go:build rapid

package aeron_test

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"

	"github.com/warrenguy/luas/aeron"
)

var offerResultNames = map[int64]string{
	-1: "NotConnected",
	-2: "BackPressured",
	-3: "AdminAction",
	-4: "Closed",
	-5: "MaxPositionExceeded",
	-6: "UnsupportedMessageLength",
}

func TestOfferResult_rapid(t *testing.T) {
	t.Parallel()
	rapid.Check(t, func(t *rapid.T) {
		raw := rapid.OneOf(
			rapid.Int64(),
			rapid.Int64Range(-8, 8),
			rapid.SampledFrom([]int64{-1, -2, -3, -4, -5, -6}),
		).Draw(t, "result")
		result := aeron.OfferResult(raw)

		position, ok := result.Position()
		require.Equal(t, raw, position)
		require.Equal(t, raw > 0, ok)

		wantBusy := raw == -2 || raw == -3
		require.Equal(t, wantBusy, result.IsBusy())

		wantRetriable := wantBusy || raw == -1
		require.Equal(t, wantRetriable, result.IsRetriable())

		if result.IsBusy() {
			require.True(t, result.IsRetriable())
		}

		if ok {
			require.False(t, result.IsBusy())
			require.False(t, result.IsRetriable())
		}

		want := "Unknown(" + strconv.FormatInt(raw, 10) + ")"
		if name, named := offerResultNames[raw]; named {
			want = name
		} else if raw >= 0 {
			want = strconv.FormatInt(raw, 10)
		}

		require.Equal(t, want, result.String())
	})
}
