package archive

import (
	"errors"
	"fmt"
	"time"

	"github.com/warrenguy/luas/aeron"
	"github.com/warrenguy/luas/internal/transportfault"
)

// ErrTransportTerminating reports transport-client termination. Errors from a
// connect-owned transport client wrap the sentinel with the conductor cause.
// Blocking calls on a caller-supplied transport client return the sentinel
// unwrapped.
var ErrTransportTerminating = errors.New("archive: transport client is terminating")

// transportTerminatingError wraps the monitor termination cause for client
// with ErrTransportTerminating. Returns nil when the monitor reports none.
func transportTerminatingError(monitor *transportfault.Monitor, client *aeron.Client) error {
	cause := monitor.TerminationCause(client)
	if cause == nil {
		return nil
	}
	return fmt.Errorf("%w: %w", ErrTransportTerminating, cause)
}

// ControlTerminalError reports a control offer retry that stopped on a result
// that is not busy.
type ControlTerminalError struct {
	Status aeron.OfferResult
}

func (err *ControlTerminalError) Error() string {
	return fmt.Sprintf(
		"archive: control offer failed: status=%s",
		err.Status.String(),
	)
}

// ControlOfferTimeoutError reports a control offer retry whose deadline
// passed after busy codes.
type ControlOfferTimeoutError struct {
	Status  aeron.OfferResult
	Timeout time.Duration
}

func (err *ControlOfferTimeoutError) Error() string {
	return fmt.Sprintf(
		"archive: control offer timed out within %s: status=%s",
		err.Timeout,
		err.Status.String(),
	)
}

// ControlOfferAttemptsError reports a control offer retry that reached
// Config.MessageRetryAttempts. Status holds the last busy code.
// Attempts counts the offers made.
type ControlOfferAttemptsError struct {
	Status   aeron.OfferResult
	Attempts int
}

func (err *ControlOfferAttemptsError) Error() string {
	return fmt.Sprintf(
		"archive: control offer failed after %d attempts: status=%s",
		err.Attempts,
		err.Status.String(),
	)
}

// ControlResponseTimeoutError reports response/descriptor await deadline expiry.
type ControlResponseTimeoutError struct {
	Operation     string
	CorrelationID int64
	Timeout       time.Duration
}

func (err *ControlResponseTimeoutError) Error() string {
	return fmt.Sprintf(
		"archive: %s timeout within %s: correlation_id=%d",
		err.Operation,
		err.Timeout,
		err.CorrelationID,
	)
}

// ControlResponseNotConnectedError reports a blocking control await that
// ended because the control response subscription has no connected image.
// It wraps ErrNotConnected.
type ControlResponseNotConnectedError struct {
	Operation     string
	CorrelationID int64
}

func (err *ControlResponseNotConnectedError) Error() string {
	return fmt.Sprintf(
		"archive: %s: response channel from archive is not connected: correlation_id=%d",
		err.Operation,
		err.CorrelationID,
	)
}

func (err *ControlResponseNotConnectedError) Unwrap() error {
	return ErrNotConnected
}

// Operation labels for ControlResponseTimeoutError.Operation and
// ControlResponseNotConnectedError.Operation.
const (
	ControlResponseAwaitOperation         = "control response"
	ListRecordingDescriptorAwaitOperation = "list recording descriptor"
	StartRecordingAwaitOperation          = "start recording"
	StopRecordingAwaitOperation           = "stop recording"
	ExtendRecordingAwaitOperation         = "extend recording"
)
