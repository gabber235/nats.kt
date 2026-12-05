package io.natskt.jetstream.internal

import io.github.oshai.kotlinlogging.KotlinLogging
import io.ktor.utils.io.ClosedWriteChannelException
import io.natskt.api.JetStreamMessage
import io.natskt.api.NatsClient
import io.natskt.api.Subscription
import io.natskt.api.internal.InternalNatsApi
import io.natskt.internal.throwOnInvalidToken
import io.natskt.jetstream.api.ConsumerInfo
import io.natskt.jetstream.api.JetStreamClient
import io.natskt.jetstream.api.consumer.JetStreamHeartbeatException
import io.natskt.jetstream.api.consumer.PushConsumer
import kotlinx.coroutines.channels.ClosedSendChannelException
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.channelFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.mapNotNull
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.launch
import kotlin.concurrent.Volatile
import kotlin.time.Clock
import kotlin.time.Duration
import kotlin.time.ExperimentalTime
import kotlin.time.Instant

private val logger = KotlinLogging.logger { }

@OptIn(InternalNatsApi::class, ExperimentalTime::class)
internal class PushConsumerImpl(
	val name: String,
	val streamName: String,
	val subscription: Subscription,
	private val js: JetStreamClient,
	initialInfo: ConsumerInfo?,
) : PushConsumer {
	/**
	 * The idle heartbeat the watchdog expects. Follows the consumer's configured idle heartbeat in
	 * [info] unless set, which tests use to provoke a missed heartbeat.
	 */
	internal var heartbeatInterval: Duration? = null
		get() = field ?: info.value?.config?.idleHeartbeat

	/** When a message, heartbeat, or flow control request last arrived, or a delivery finished. */
	@Volatile internal var lastActivity: Instant? = null

	/** True while a delivery waits for the collector, which stops reading heartbeats meanwhile. */
	@Volatile private var delivering: Boolean = false

	init {
		name.throwOnInvalidToken()
		streamName.throwOnInvalidToken()
	}

	override val info = MutableStateFlow(initialInfo)

	override val messages: Flow<JetStreamMessage> =
		channelFlow {
			lastActivity = Clock.System.now()
			val watchdog = launch { heartbeatWatchdog() }
			try {
				subscription.messages
					.onEach {
						lastActivity = Clock.System.now()
					}.collect { msg ->
						when (msg.status) {
							HEARTBEAT_STATUS -> replyToHeartbeatOrFlowControl(js.client, msg)
							null -> {
								delivering = true
								try {
									send(wrapJetstreamMessage(msg, js))
								} finally {
									// Refresh first, so the watchdog never sees an idle consumer with a stale time.
									lastActivity = Clock.System.now()
									delivering = false
								}
							}
							else -> {}
						}
					}
			} finally {
				watchdog.cancel()
			}
		}

	override suspend fun updateConsumerInfo(): Result<ConsumerInfo> {
		val new = js.getConsumerInfo(streamName, name)
		new.onSuccess { info.value = it }
		return new
	}

	override fun close() {
		js.client.scope.launch {
			try {
				subscription.unsubscribe()
			} catch (_: ClosedWriteChannelException) {
				// ignore if this runs on a closed connection
			} catch (_: ClosedSendChannelException) {
				// ignore if this runs on a closed connection
			}
		}
	}

	/**
	 * Ends [messages] with a [JetStreamHeartbeatException] once the server sent nothing for three
	 * idle heartbeat intervals, for example because it dropped the consumer or the client missed
	 * its traffic across a reconnect. Time spent waiting for the collector does not count, since
	 * heartbeats are not read meanwhile. Waits without polling while the consumer has no idle heartbeat.
	 * The owner unsubscribes through [close], as it does for any other end of [messages]; doing it
	 * here could end the delivery loop first and lose the error.
	 */
	private suspend fun heartbeatWatchdog() {
		while (true) {
			val interval =
				heartbeatInterval?.takeIf { it > Duration.ZERO }
					?: info.mapNotNull { it?.config?.idleHeartbeat?.takeIf { beat -> beat > Duration.ZERO } }.first()
			delay(interval)

			val timeout = interval * MISSED_HEARTBEATS
			// Read delivering first: a delivery refreshes lastActivity before it clears delivering, so
			// once delivering reads false, the lastActivity read after it is at least that fresh.
			val busy = delivering
			val silence = Clock.System.now() - (lastActivity ?: continue)
			if (!busy && silence > timeout) {
				throw JetStreamHeartbeatException(
					"PushConsumer($streamName/$name) received no heartbeat for $silence",
				)
			}
		}
	}

	companion object {
		/** How many idle heartbeat intervals may pass without traffic before the consumer fails. */
		private const val MISSED_HEARTBEATS = 3

		internal suspend fun newSubscription(
			client: NatsClient,
			subject: String?,
			eager: Boolean = false,
		): Subscription {
			val subject = subject ?: client.nextInbox()
			// Default eager = false is intentional: SUB is sent on first collector attach. Push
			// consumers configure the server with flow_control=true, so the server holds messages
			// until the client acks the flow-control handshake — which can't happen until SUB
			// reaches the server. Sending SUB eagerly here would let the server start pushing into
			// the bus SharedFlow before the collector attaches, and replay=1 would discard all but
			// the latest message.
			return client.subscribe(
				subject = subject,
				queueGroup = null,
				eager = eager,
				replayBuffer = 1,
				unsubscribeOnLastCollector = false,
			)
		}
	}
}
