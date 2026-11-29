//go:build testhooks

package conductor

import (
	"github.com/warrenguy/luas/aeron/cnc"
	"github.com/warrenguy/luas/aeron/logbuffer"
	"github.com/warrenguy/luas/atomicbuffer"
	"github.com/warrenguy/luas/broadcast"
	"github.com/warrenguy/luas/internal/testhook"
	"github.com/warrenguy/luas/ringbuffer"
)

const testRingDataCapacity = 4096

var lingerSweepBlockers = testhook.NewRegistry[*Conductor, func()]()

var receiveNextHooks = testhook.NewRegistry[*CopyBroadcastReceiver, func()]()

var receiveCopiedHooks = testhook.NewRegistry[*CopyBroadcastReceiver, func()]()

var receiveValidatedHooks = testhook.NewRegistry[*CopyBroadcastReceiver, func()]()

func registerSubscriptionHook(
	conductor *Conductor,
	registrationID int64,
	sub SubscriptionHandle,
) {
	conductor.underResourceWriteLock(func() {
		conductor.insertSubscription(registrationID, sub)
	})
}

func registerPublicationHook(
	conductor *Conductor,
	registrationID int64,
	publication PublicationHandle,
) {
	conductor.underResourceWriteLock(func() {
		conductor.insertPublication(registrationID, publication)
	})
}

func removePublicationHook(conductor *Conductor, registrationID int64) {
	conductor.underResourceWriteLock(func() {
		conductor.removePublication(registrationID)
	})
}

func removeSubscriptionHook(conductor *Conductor, registrationID int64) {
	conductor.underResourceWriteLock(func() {
		conductor.removeSubscription(registrationID)
	})
}

func acquireLogBuffersHook(
	conductor *Conductor,
	logFileName string,
) (*logbuffer.LogBuffers, error) {
	var buffers *logbuffer.LogBuffers
	var err error
	conductor.underResourceWriteLock(func() {
		buffers, err = conductor.acquireLogBuffers(logFileName)
	})
	return buffers, err
}

func logBuffersRegistryHook(conductor *Conductor) *LogBuffersRegistry {
	return conductor.logBuffersRegistry
}

func publicationCountHook(conductor *Conductor) int {
	return withResourceRead(conductor, conductor.publicationCount)
}

func subscriptionCountHook(conductor *Conductor) int {
	return withResourceRead(conductor, conductor.subscriptionCount)
}

func logBuffersRegistryRefCountHook(
	registry *LogBuffersRegistry,
	logFileName string,
) int32 {
	return registry.refCount(logFileName)
}

func logBuffersRegistryContainsHook(
	registry *LogBuffersRegistry,
	logFileName string,
) bool {
	return registry.contains(logFileName)
}

func logBuffersRegistryLingerScheduledHook(registry *LogBuffersRegistry) int {
	return registry.lingerScheduledCount()
}

func logBuffersRegistryCountScheduledLingersHook(registry *LogBuffersRegistry) int {
	return registry.countScheduledLingers()
}

func lingerDeadlineNsHook(registry *LogBuffersRegistry, logFileName string) int64 {
	return registry.lingerDeadlineNs(logFileName)
}

func invokeLingerSweepBlocker(conductor *Conductor) {
	if blocker := lingerSweepBlockers.Load(conductor); blocker != nil {
		blocker()
	}
}

func invokeReceiveNextHook(copyReceiver *CopyBroadcastReceiver) {
	if hook := receiveNextHooks.Load(copyReceiver); hook != nil {
		hook()
	}
}

func invokeReceiveCopiedHook(copyReceiver *CopyBroadcastReceiver) {
	if hook := receiveCopiedHooks.Load(copyReceiver); hook != nil {
		hook()
	}
}

func invokeReceiveValidatedHook(copyReceiver *CopyBroadcastReceiver) {
	if hook := receiveValidatedHooks.Load(copyReceiver); hook != nil {
		hook()
	}
}

func setCountersReaderHook(conductor *Conductor, reader *cnc.CountersReader) {
	conductor.countersReader = reader
}

func setErrorHandlerHook(conductor *Conductor, handler func(error)) {
	conductor.config.ErrorHandler = handler
}

func eventsAdapterHook(conductor *Conductor) *DriverEventsAdapter {
	return conductor.eventsAdapter
}

func copyReceiverHook(adapter *DriverEventsAdapter) *CopyBroadcastReceiver {
	return adapter.copyReceiver
}

func setReceivedCorrelationIDHook(conductor *Conductor, correlationID int64) {
	conductor.receivedCorrelationID = correlationID
}

func publicationReadyHook(conductor *Conductor, event PublicationBuffersReady) {
	conductor.handlePublicationReady(event)
}

func exclusivePublicationReadyHook(conductor *Conductor, event PublicationBuffersReady) {
	conductor.handleExclusivePublicationReady(event)
}

func completePendingHook(
	conductor *Conductor,
	correlationID int64,
	int32Value int32,
	err error,
) error {
	if err == nil {
		if conductor.NextSessionID(correlationID, int32Value) {
			return nil
		}
		return ErrPendingNotFound
	}
	registration, ok := conductor.pending.Get(correlationID)
	if !ok {
		return ErrPendingNotFound
	}
	registration.Err = err
	conductor.receivedCorrelationID = correlationID
	return nil
}

func newConductorUncheckedHook(
	config Config,
	countersReader *cnc.CountersReader,
) (*Conductor, error) {
	if countersReader == nil {
		meta := make([]byte, cnc.CounterMetadataLength)
		values := make([]byte, cnc.CounterValueLength)
		reader, err := cnc.NewCountersReader(meta, values)
		if err != nil {
			return nil, err
		}
		countersReader = reader
	}

	ringBuffer := atomicbuffer.Wrap(
		make([]byte, ringbuffer.TotalBufferLength(testRingDataCapacity)),
	)
	ring, err := ringbuffer.NewManyToOneRingBuffer(ringBuffer)
	if err != nil {
		return nil, err
	}
	if config.EpochClock != nil {
		ring.SetConsumerHeartbeatTime(config.EpochClock())
	}

	broadcastBuffer := atomicbuffer.Wrap(
		make([]byte, broadcast.TotalBufferLength(testRingDataCapacity)),
	)
	broadcastReceiver, err := broadcast.NewBroadcastReceiver(broadcastBuffer)
	if err != nil {
		return nil, err
	}

	return newConductor(
		NewDriverProxy(ring, config.ClientID),
		broadcastReceiver,
		countersReader,
		config,
	), nil
}

func assertInvokeImageHandlerUnderWriteLock(savedDepth int32) {
	if savedDepth <= 0 {
		panic("conductor: invokeImageHandler called without resource write lock")
	}
}
