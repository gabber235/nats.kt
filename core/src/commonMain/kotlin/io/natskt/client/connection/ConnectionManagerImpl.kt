package io.natskt.client.connection

import io.github.oshai.kotlinlogging.KotlinLogging
import io.ktor.http.Url
import io.ktor.util.collections.ConcurrentMap
import io.natskt.api.CloseReason
import io.natskt.api.ConnectionClosedException
import io.natskt.api.ConnectionState
import io.natskt.api.NatsClientException
import io.natskt.api.internal.ProtocolEngine
import io.natskt.client.ClientConfiguration
import io.natskt.client.NatsServerAddress
import io.natskt.internal.ClientOperation
import io.natskt.internal.InternalSubscriptionHandler
import io.natskt.internal.OperationSerializerImpl
import io.natskt.internal.PendingRequest
import io.natskt.internal.ServerOperation
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.flatMapLatest
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlin.concurrent.Volatile
import kotlin.time.Clock
import kotlin.time.Duration

private val logger = KotlinLogging.logger { }

internal const val LAME_DUCK_BACKOFF_MILLIS: Long = 60_000

@OptIn(ExperimentalCoroutinesApi::class)
internal class ConnectionManagerImpl(
	val config: ClientConfiguration,
	val subscriptions: ConcurrentMap<String, InternalSubscriptionHandler>,
	val pendingRequests: ConcurrentMap<String, PendingRequest>,
) {
	internal val current: MutableStateFlow<ProtocolEngine> = MutableStateFlow(ProtocolEngine.Empty)

	val connectionState: StateFlow<ConnectionState> = current.flatMapLatest { it.state }.stateIn(config.scope, SharingStarted.WhileSubscribed(), current.value.state.value)

	val serverInfo = MutableStateFlow<ServerOperation.InfoOp?>(null)

	private val allServers = mutableSetOf<NatsServerAddress>().apply { addAll(config.servers) }
	private val lameDuckServers = mutableMapOf<NatsServerAddress, Long>()

	private var failureCount = 0

	internal var reconnectJob: Job? = null
		private set

	internal var lastCloseReason: CloseReason? = null
		private set

	/** Whether the reconnect loop ended, so no connection follows. */
	@Volatile
	internal var stoppedReconnecting = false
		private set

	private val parser =
		OperationSerializerImpl(
			maxControlLineBytes = config.maxControlLineBytes,
			maxPayloadBytes = config.maxPayloadBytes,
		)

	fun start() {
		lastCloseReason = null
		stoppedReconnecting = false
		reconnectJob =
			config.scope.launch {
				var ranOut = false
				try {
					while (config.maxReconnects == null || failureCount < config.maxReconnects) {
						val address = selectAddress()
						current.emit(
							ProtocolEngineImpl(
								transportFactory = config.transportFactory,
								address = address,
								parser = parser,
								subscriptions = subscriptions,
								pendingRequests = pendingRequests,
								serverInfo = serverInfo,
								credentials = config.credentials,
								name = config.name,
								tlsRequired = config.tlsRequired,
								tlsConfig = config.tlsConfig,
								socketKeepAlive = config.socketKeepAlive,
								pingInterval = config.pingInterval,
								maxPingsOut = config.maxPingsOut,
								noResponders = config.noResponders,
								echo = config.echo,
								supportUtf8Subjects = config.supportUtf8Subjects,
								operationBufferCapacity = config.operationBufferCapacity,
								writeBufferLimitBytes = config.writeBufferLimitBytes,
								scope = config.scope,
							),
						)

						val eventJob =
							config.scope
								.launch {
									serverInfo.collect {
										when (it) {
											is ServerOperation.InfoOp -> {
												val newServers =
													it.connectUrls
														?.map { url ->
															NatsServerAddress(Url(url))
														}.orEmpty()

												if (newServers.isNotEmpty()) {
													allServers.clear()
													allServers.add(address)
													allServers.addAll(newServers)
												} else if (allServers.isEmpty()) {
													allServers.add(address)
												}
												if (it.ldm == true) {
													markLameDuck(address)
												}
											}
											else -> { }
										}
									}
								}

						current.value.start()

						val closed = current.value.closed.await()
						lastCloseReason = closed
						logger.debug { "closed. reason: $closed" }
						eventJob.cancel()
						when (closed) {
							is CloseReason.IoError, CloseReason.HandshakeRejected -> failureCount++
							else -> failureCount = 0
						}
						delay(config.reconnectDebounceMs)
					}
					logger.debug { "maxReconnects exceeded" }
					ranOut = true
				} finally {
					// The client may cancel its own scope right after stop, so the sweep finishes first.
					withContext(NonCancellable) { stopReconnecting(ranOut) }
				}
			}
	}

	/**
	 * Ends every registered subscription once no connection follows, because the reconnects ran out
	 * or the client closed; otherwise they, and any subscription registered during the last outage,
	 * would report themselves active while nothing reaches them. [stoppedReconnecting] is set first,
	 * so a subscription registered meanwhile either is in this sweep or sees the client closed. The
	 * last failure is the cause only when the reconnects [ranOut]; after a close it may be an outage
	 * the client already recovered from.
	 */
	private suspend fun stopReconnecting(ranOut: Boolean) {
		stoppedReconnecting = true
		val cause = if (ranOut) (lastCloseReason as? CloseReason.IoError)?.cause else null
		val error = ConnectionClosedException("the client stopped reconnecting", cause)
		for ((sid, subscription) in subscriptions) {
			subscription.end(error)
			subscriptions.remove(sid)
		}
	}

	suspend fun stop() {
		// Waits for the sweep that ends every subscription, which must finish before the client closes its scope.
		reconnectJob?.cancelAndJoin() ?: logger.warn { "closing connection pool, but no manager job is active" }
		current.value.close()
	}

	suspend fun send(op: ClientOperation) = current.value.send(op)

	internal fun markLameDuck(
		address: NatsServerAddress,
		timestamp: Long = Clock.System.now().toEpochMilliseconds(),
	) {
		lameDuckServers[address] = timestamp
	}

	internal fun selectAddress(now: Long = Clock.System.now().toEpochMilliseconds()): NatsServerAddress {
		if (allServers.isEmpty()) {
			throw NatsClientException("no servers available")
		}
		pruneLameDuck(now)
		val viable =
			allServers.filterNot { address ->
				val markedAt = lameDuckServers[address]
				markedAt != null && now - markedAt < LAME_DUCK_BACKOFF_MILLIS
			}
		val pool = viable.ifEmpty { allServers.toList() }
		return pool.shuffled().first()
	}

	private fun pruneLameDuck(now: Long) {
		lameDuckServers.removeIf { entry ->
			now - entry.value >= LAME_DUCK_BACKOFF_MILLIS
		}
	}

	suspend fun ping() = current.value.ping()

	suspend fun roundTrip() = current.value.roundTrip()

	suspend fun drain(timeout: Duration) = current.value.drain(timeout)

	suspend fun flush() = current.value.flush()
}

private fun <K, V> MutableMap<K, V>.removeIf(predicate: (Map.Entry<K, V>) -> Boolean) =
	forEach {
		if (predicate(it)) remove(it.key)
	}
