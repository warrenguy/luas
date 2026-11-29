//go:build !testhooks

package conductor

// suspendResourceWriteLock calls this before unlocking for image handlers.
// The testhooks version panics when savedDepth <= 0. That catches an
// invokeImageHandler call off the mutation-scope write-lock path.
func assertInvokeImageHandlerUnderWriteLock(savedDepth int32) {}

// service calls this before the linger sweep, under the resourceMu write
// lock. The testhooks version runs the blocker registered for conductor.
func invokeLingerSweepBlocker(conductor *Conductor) {}

// pollAndCopy calls this after ReceiveNext and before the lap check.
// The testhooks version runs the receive next hook registered for copyReceiver.
func invokeReceiveNextHook(copyReceiver *CopyBroadcastReceiver) {}

// pollAndCopy calls this after the copy and before Validate.
// The testhooks version runs the receive copied hook registered for
// copyReceiver.
func invokeReceiveCopiedHook(copyReceiver *CopyBroadcastReceiver) {}

// deliverCopied calls this after Validate and before the handler.
// The testhooks version runs the receive validated hook registered for
// copyReceiver.
func invokeReceiveValidatedHook(copyReceiver *CopyBroadcastReceiver) {}
