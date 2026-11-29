package aeron_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/warrenguy/luas/aeron"
)

func TestOfferResult_String(t *testing.T) {
	tests := []struct {
		name   string
		result aeron.OfferResult
		want   string
	}{
		{name: "notConnected", result: aeron.NotConnected, want: "NotConnected"},
		{name: "backPressured", result: aeron.BackPressured, want: "BackPressured"},
		{name: "adminAction", result: aeron.AdminAction, want: "AdminAction"},
		{name: "closed", result: aeron.Closed, want: "Closed"},
		{name: "maxPositionExceeded", result: aeron.MaxPositionExceeded, want: "MaxPositionExceeded"},
		{
			name:   "unsupportedMessageLength",
			result: aeron.UnsupportedMessageLength,
			want:   "UnsupportedMessageLength",
		},
		{name: "positiveStreamPosition", result: 128, want: "128"},
		{name: "zero", result: 0, want: "0"},
		{name: "unknownNegative", result: -99, want: "Unknown(-99)"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, tc.result.String())
		})
	}
}

func TestOfferResult_predicates(t *testing.T) {
	tests := []struct {
		name           string
		result         aeron.OfferResult
		wantPosition   int64
		wantPositionOK bool
		wantBusy       bool
		wantRetriable  bool
	}{
		{name: "success", result: 1, wantPosition: 1, wantPositionOK: true},
		{name: "zero", result: 0, wantPosition: 0},
		{
			name:          "notConnected",
			result:        aeron.NotConnected,
			wantPosition:  int64(aeron.NotConnected),
			wantRetriable: true,
		},
		{
			name:          "backPressured",
			result:        aeron.BackPressured,
			wantPosition:  int64(aeron.BackPressured),
			wantBusy:      true,
			wantRetriable: true,
		},
		{
			name:          "adminAction",
			result:        aeron.AdminAction,
			wantPosition:  int64(aeron.AdminAction),
			wantBusy:      true,
			wantRetriable: true,
		},
		{name: "closed", result: aeron.Closed, wantPosition: int64(aeron.Closed)},
		{
			name:         "maxPositionExceeded",
			result:       aeron.MaxPositionExceeded,
			wantPosition: int64(aeron.MaxPositionExceeded),
		},
		{
			name:         "unsupportedMessageLength",
			result:       aeron.UnsupportedMessageLength,
			wantPosition: int64(aeron.UnsupportedMessageLength),
		},
		{name: "unknownNegative", result: -99, wantPosition: -99},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			position, ok := tc.result.Position()
			require.Equal(t, tc.wantPosition, position)
			require.Equal(t, tc.wantPositionOK, ok)
			require.Equal(t, tc.wantBusy, tc.result.IsBusy())
			require.Equal(t, tc.wantRetriable, tc.result.IsRetriable())
		})
	}
}
