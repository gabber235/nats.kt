package io.natskt.internal

import io.github.oshai.kotlinlogging.KotlinLogging
import io.natskt.api.Message
import io.natskt.api.SlowConsumerException
import io.natskt.api.Subject
import io.natskt.api.Subscription
import io.natskt.api.internal.InternalNatsApi
import io.natskt.api.internal.OnSubscriptionStart
import io.natskt.api.internal.OnSubscriptionStop
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.channelFlow
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.onSubscription
import kotlinx.coroutines.flow.takeWhile
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlin.concurrent.Volatile

private val logger = KotlinLogging.logger { }

@OptIn(InternalNatsApi::class)
internal class SubscriptionImpl(
	override val subject: Subject,
	override val queueGroup: String?,
	override val sid: String,
	private val scope: CoroutineScope,
	private val onStart: OnSubscriptionStart,
	private val onStop: OnSubscriptionStop,
	/**
	 * Start listening for messages as soon as the subscription is constructed,
	 * instead of when the first collector on [messages] starts
	 */
	eagerSubscribe: Boolean = true,
	/**
	 * Unsubscribe when the last collector stops (debounced)
	 */
	private val unsubscribeOnLastCollector: Boolean,
	private val stopDebounceMillis: Long = 500L,
	prefetchReplay: Int,
	extraBufferCapacity: Int = 1024,
) : Subscription,
	InternalSubscriptionHandler {
	/** How many messages the subscription holds for its slowest collector. */
	private val capacity = prefetchReplay + extraBufferCapacity

	/**
	 * Holds messages for the collectors. A full buffer fails [emit] instead of dropping or
	 * suspending: suspending would stall the connection's reader and every other subscription.
	 * Without collectors nothing is held beyond the replay, as before. A `null` follows the last
	 * message after a [failure], so each collector first receives everything held for it.
	 *
	 * The end marker needs a free slot, and a slot frees only once every collector took the oldest
	 * message. So after a failure a fast collector receives its error only when the slowest collector
	 * catches up far enough to free one; until then it waits. Order and completeness still hold for
	 * every collector: each receives every held message, then the error.
	 */
	private val bus =
		MutableSharedFlow<Message?>(
			replay = prefetchReplay,
			extraBufferCapacity = extraBufferCapacity,
			onBufferOverflow = BufferOverflow.SUSPEND,
		)

	override val isActive = MutableStateFlow(false)

	@InternalNatsApi
	override val collectors = bus.subscriptionCount

	@Volatile
	private var closed = false

	@Volatile
	override var remainingDeliveries: Int? = null
		private set

	/** Why the subscription stopped on its own, which ends [messages] with this error. */
	@InternalNatsApi
	override val failure = MutableStateFlow<Throwable?>(null)

	override val messages: Flow<Message> =
		channelFlow {
			val activeStateWatcherJob =
				launch(start = CoroutineStart.UNDISPATCHED) {
					// suspend until the status becomes active for the first time
					isActive.filter { active -> active }.first()

					isActive.filter { active -> !active }.collect {
						// After a failure the end marker closes the channel once the held messages are handed over.
						if (failure.value == null) channel.close()
					}
				}

			try {
				bus
					// A collector that registers after the failure never receives the end marker.
					.onSubscription { failure.value?.let { throw it } }
					.takeWhile { message -> message != null }
					.collect { message -> send(message!!) }
				// The end marker arrived: what was handed over is still received, then the failure.
				channel.close(failure.value)
			} finally {
				activeStateWatcherJob.cancel()
			}
		}

	private val lifecycle = Mutex()
	private var stopJob: Job? = null
	private var interestWatchJob: Job? = null

	init {
		if (eagerSubscribe) {
			scope.launch {
				try {
					ensureStarted()
				} catch (e: CancellationException) {
					throw e
				} catch (e: Throwable) {
					// Nothing collects yet, so the failure is how the subscriber learns the SUB never went out.
					fail(e)
				}
			}
		}

		interestWatchJob =
			scope.launch {
				var initialised = false
				bus.subscriptionCount.collect { count ->
					if (count > 0) {
						cancelStopIfAny()
						ensureStarted()
						initialised = true
					} else if (initialised && unsubscribeOnLastCollector) {
						scheduleStop()
					}
				}
			}
	}

	override suspend fun emit(msg: Message) {
		if (failure.value != null) return
		if (!bus.tryEmit(msg)) {
			fail(SlowConsumerException(subject.raw, capacity))
			return
		}
		val current = remainingDeliveries ?: return
		val next = current - 1
		if (next <= 0) {
			remainingDeliveries = 0
			scope.launch { ensureStopped() }
		} else {
			remainingDeliveries = next
		}
	}

	/**
	 * Stops the subscription because it can no longer deliver every message, or never started: the
	 * server side subscription ends and each collector receives [error] after every message held for it.
	 */
	private fun fail(error: Throwable) {
		logger.warn { "Stopping subscription $sid on ${subject.raw}: ${error.message}" }
		failure.value = error
		closed = true
		// Stopping below skips a subscription that never started, which still watches its collectors.
		interestWatchJob?.cancel()
		cancelStopIfAny()
		scope.launch { ensureStopped() }
		// Waits for room behind the held messages; emit adds nothing after the failure.
		scope.launch { bus.emit(null) }
	}

	override suspend fun end(error: Throwable) {
		if (failure.value != null) return
		logger.debug { "Ending subscription $sid on ${subject.raw}: ${error.message}" }
		failure.value = error
		closed = true
		interestWatchJob?.cancel()
		cancelStopIfAny()
		runCatching { ensureStopped() }
			.onFailure { logger.debug(it) { "failed to stop subscription $sid" } }
		// A slow collector holds the buffer full; the end marker then waits for room behind its messages.
		if (!bus.tryEmit(null)) scope.launch { bus.emit(null) }
	}

	private suspend fun ensureStarted(): Unit =
		lifecycle.withLock {
			if (closed || isActive.value) return
			runCatching {
				onStart(this, sid, subject.raw, queueGroup)
			}.onFailure {
				logger.error(it) { "Failed to start subscription $sid on ${subject.raw}" }
				throw it
			}
			isActive.emit(true)
		}

	private suspend fun ensureStopped(): Unit =
		lifecycle.withLock {
			logger.trace { "Dropping subscription $sid" }
			if (!isActive.value) return
			interestWatchJob?.cancel()
			interestWatchJob = null
			onStop(sid, null)
			isActive.emit(false)
		}

	private fun cancelStopIfAny() {
		stopJob?.cancel()
		stopJob = null
	}

	private fun scheduleStop() {
		if (closed) return
		cancelStopIfAny()
		stopJob =
			scope.launch {
				delay(stopDebounceMillis)
				if (bus.subscriptionCount.value == 0) {
					ensureStopped()
				}
			}
	}

	override suspend fun unsubscribe() {
		closed = true
		// Stopping below skips a subscription that never started, which still watches its collectors.
		interestWatchJob?.cancel()
		cancelStopIfAny()
		ensureStopped()
	}

	override suspend fun unsubscribe(after: Int) {
		require(after > 0) { "after must be positive" }
		if (closed) return
		cancelStopIfAny()
		remainingDeliveries = after
		onStop(sid, after)
	}

	override fun close() {
		interestWatchJob?.cancel()
	}
}
