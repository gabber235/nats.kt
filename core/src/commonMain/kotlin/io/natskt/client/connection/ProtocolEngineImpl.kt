@file:OptIn(InternalNatsApi::class)

package io.natskt.client.connection

import io.github.oshai.kotlinlogging.KotlinLogging
import io.ktor.util.collections.ConcurrentMap
import io.natskt.api.AuthPayload
import io.natskt.api.AuthProviderScope
import io.natskt.api.CloseReason
import io.natskt.api.ConnectionClosedException
import io.natskt.api.ConnectionPhase
import io.natskt.api.ConnectionState
import io.natskt.api.Credentials
import io.natskt.api.StaleConnectionException
import io.natskt.api.internal.InternalNatsApi
import io.natskt.api.internal.OperationSerializer
import io.natskt.api.internal.ProtocolEngine
import io.natskt.api.toPublicApi
import io.natskt.client.NatsServerAddress
import io.natskt.client.SocketKeepAliveConfig
import io.natskt.client.TlsConfig
import io.natskt.client.transport.Transport
import io.natskt.client.transport.TransportFactory
import io.natskt.internal.ClientOperation
import io.natskt.internal.InternalSubscriptionHandler
import io.natskt.internal.MessageInternal
import io.natskt.internal.Operation
import io.natskt.internal.ParsedOutput
import io.natskt.internal.PendingRequest
import io.natskt.internal.ServerOperation
import io.natskt.nkeys.NKeySeed
import io.natskt.nkeys.NKeys
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.DelicateCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.selects.select
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.concurrent.Volatile
import kotlin.coroutines.resume
import kotlin.jvm.JvmInline
import kotlin.time.Clock
import kotlin.time.Duration
import kotlin.time.Instant

private val logger = KotlinLogging.logger { }

internal class ProtocolEngineImpl(
	private val transportFactory: TransportFactory,
	private val address: NatsServerAddress,
	private val parser: OperationSerializer,
	private val subscriptions: Map<String, InternalSubscriptionHandler>,
	private val pendingRequests: ConcurrentMap<String, PendingRequest>,
	override val serverInfo: MutableStateFlow<ServerOperation.InfoOp?>,
	private val credentials: Credentials?,
	private val name: String?,
	private val tlsRequired: Boolean,
	private val tlsConfig: TlsConfig,
	private val socketKeepAlive: SocketKeepAliveConfig?,
	private val pingInterval: Duration?,
	private val maxPingsOut: Int,
	private val noResponders: Boolean,
	private val echo: Boolean,
	private val supportUtf8Subjects: Boolean,
	private val operationBufferCapacity: Int,
	private val writeBufferLimitBytes: Int,
	private val scope: CoroutineScope,
) : ProtocolEngine {
	override val state = MutableStateFlow(ConnectionState.Uninitialised)
	override val closed = CompletableDeferred<CloseReason>()

	private var transport: Transport? = null

	/** Set under [subscribing] once the connection opened, and read without it for publishes. */
	@Volatile
	private var writerCommands: Channel<OutboundCommand>? = null
	private var writerJob: Job? = null
	private var pingHeartbeatJob: Job? = null

	/** Reads what the server sends on this connection; internal so tests can see that it ended. */
	internal var readLoop: Job? = null
		private set

	private var rttMeasureStart: Instant? = null

	/**
	 * Orders SUB and UNSUB on this connection: each subscription is subscribed on it exactly once, and
	 * an UNSUB never overtakes the SUB it ends. It also covers opening the connection, so nothing
	 * reaches the writer before CONNECT and the subscriptions sent again.
	 */
	private val subscribing = Mutex()

	/**
	 * The sids subscribed on this connection and not yet unsubscribed. Guarded by [subscribing].
	 * Internal so tests can check that it stays bounded.
	 */
	internal val subscribed = HashSet<String>()

	@Volatile
	private var outstandingPings: Int = 0

	init {
		closed.invokeOnCompletion {
			writerCommands?.close()
			writerJob?.cancel()
			pingHeartbeatJob?.cancel()
		}
	}

	internal suspend fun buildConnectOp(info: ServerOperation.InfoOp): ClientOperation.ConnectOp {
		val auth = resolveAuth(info, credentials)
		return ClientOperation.ConnectOp(
			verbose = false,
			pedantic = false,
			tlsRequired = tlsRequired,
			authToken = auth.authToken,
			user = auth.username,
			pass = auth.password,
			name = name,
			protocol = 1,
			echo = echo,
			sig = auth.signature,
			jwt = auth.jwt,
			noResponders = noResponders,
			headers = true,
			nkey = auth.nkey,
			utf8Only = if (supportUtf8Subjects) true else null,
		)
	}

	internal suspend fun resolveAuth(
		info: ServerOperation.InfoOp,
		credentials: Credentials?,
	): AuthPayload {
		val urlUser = address.url.user?.takeIf { it.isNotBlank() }
		val urlPassword = address.url.password?.takeIf { it.isNotBlank() }

		val creds = credentials ?: return AuthPayload(username = urlUser, password = urlPassword)
		return when (creds) {
			is Credentials.Password -> {
				val user = creds.username.takeUnless { it.isBlank() } ?: urlUser
				val pass = creds.password.takeUnless { it.isBlank() } ?: urlPassword
				AuthPayload(username = user, password = pass)
			}

			is Credentials.Jwt -> buildNKeyAuth(info, creds.nkey, creds.token)
			is Credentials.Nkey -> buildNKeyAuth(info, creds.key, null)
			is Credentials.File -> {
				val parsed = NKeys.parseCreds(creds.content)
				buildNKeyAuth(info, parsed.seed, parsed.jwt)
			}

			is Credentials.Custom -> {
				creds.provider.withScope(AuthProviderScope, info.toPublicApi())
			}
		}
	}

	private suspend fun buildNKeyAuth(
		info: ServerOperation.InfoOp,
		seedValue: String,
		jwt: String?,
	): AuthPayload {
		if (seedValue.isBlank()) {
			throw IllegalArgumentException("NKey seed cannot be blank")
		}
		return buildNKeyAuth(info, NKeys.parseSeed(seedValue), jwt)
	}

	private suspend fun buildNKeyAuth(
		info: ServerOperation.InfoOp,
		seed: NKeySeed,
		jwt: String?,
	): AuthPayload {
		val nonce = info.nonce ?: return AuthPayload()
		val signature = seed.signNonce(nonce)
		return AuthPayload(jwt = jwt, signature = signature, nkey = seed.getPublicKey())
	}

	override suspend fun send(op: ClientOperation) {
		when (op) {
			is ClientOperation.SubOp ->
				subscribing.withLock {
					// A subscription registered while this connection opened was already subscribed by open.
					if (op.sid in subscribed) return
					write(op)
					subscribed += op.sid
				}

			is ClientOperation.UnSubOp ->
				subscribing.withLock {
					// A limited UNSUB leaves the subscription on the server until its last message.
					if (op.maxMsgs == null) subscribed -= op.sid
					write(op)
				}

			else -> write(op)
		}
	}

	private suspend fun write(op: ClientOperation) {
		val commands = writerCommands ?: throw ConnectionClosedException("cannot send with no connection open")
		commands.enqueue(op)
	}

	/**
	 * Queues [op] for the writer. A writer that stopped closed this channel, with the write error as
	 * its cause when a write failed, and sending then rethrows that cause; either way the connection
	 * is gone, so this raises [ConnectionClosedException] and callers treat it as an outage.
	 */
	@OptIn(DelicateCoroutinesApi::class)
	private suspend fun Channel<OutboundCommand>.enqueue(op: ClientOperation) {
		try {
			send(OutboundCommand.Op(op))
		} catch (e: CancellationException) {
			throw e
		} catch (e: Throwable) {
			if (!isClosedForSend) throw e
			throw ConnectionClosedException("the connection closed", e)
		}
	}

	/**
	 * Queues CONNECT and then subscribes every registered subscription on [commands], with the limit
	 * of one that unsubscribes after a number of messages, and only then makes the writer reachable
	 * for [send]. The server forgets a client's subscriptions when its connection ends, so without this
	 * every subscription would stall silently after a reconnect. Runs ahead of the PING whose PONG
	 * marks the connection as connected, and ahead of any publish, as nats.go resends its
	 * subscriptions before it flushes pending publishes and reports the reconnect. Holding
	 * [subscribing] throughout means a subscription registered meanwhile is either in this pass or
	 * sends its own SUB once the writer is reachable; one that unsubscribed is no longer registered.
	 */
	private suspend fun open(
		connect: ClientOperation.ConnectOp,
		commands: Channel<OutboundCommand>,
	) = subscribing.withLock {
		commands.enqueue(connect)
		for ((sid, subscription) in subscriptions) {
			val remaining = subscription.remainingDeliveries
			// The subscription is ending; the server would deliver nothing more to it.
			if (remaining == 0) continue
			commands.enqueue(ClientOperation.SubOp(subject = subscription.subject.raw, queueGroup = subscription.queueGroup, sid = sid))
			if (remaining != null) commands.enqueue(ClientOperation.UnSubOp(sid, remaining))
			subscribed += sid
		}
		writerCommands = commands
	}

	override suspend fun start() {
		state.mutate { phase = ConnectionPhase.Connecting }
		transport =
			runCatching {
				transportFactory.connect(address, scope.coroutineContext, tlsConfig, socketKeepAlive)
			}.getOrElse {
				logger.error(it) { "failed to open transport to ${address.url}" }
				state.mutate { phase = ConnectionPhase.Failed }
				closed.complete(CloseReason.IoError(it))
				return
			}

		if (tlsConfig.tlsFirst) {
			logger.trace { "tlsFirst: upgrading connection to TLS before INFO" }
			transport =
				runCatching {
					transport!!.upgradeTLS()
				}.getOrElse {
					logger.error(it) { "TLS-first upgrade failed for ${address.url}" }
					state.mutate { phase = ConnectionPhase.Failed }
					runCatching { transport?.close() }
					closed.complete(CloseReason.IoError(it))
					return
				}
		}

		val parsedInfo =
			runCatching { parser.parse(transport!!.incoming) }
				.getOrElse {
					logger.error(it) { "failed to read INFO from ${address.url}" }
					state.mutate { phase = ConnectionPhase.Failed }
					runCatching { transport?.close() }
					closed.complete(CloseReason.IoError(it))
					return
				}
		val info =
			parsedInfo as? ServerOperation.InfoOp
				?: run {
					state.mutate { phase = ConnectionPhase.Failed }
					closed.complete(CloseReason.ProtocolError("Server did not open connection with an INFO operation"))
					runCatching { transport?.close() }
					return
				}
		serverInfo.value = info

		if (info.ldm == true) {
			enterLameDuckMode()
			return
		}

		if (!tlsConfig.tlsFirst && ((info.tlsRequired == true) || tlsRequired)) {
			logger.trace { "upgrading connection to TLS" }
			transport =
				runCatching {
					transport!!.upgradeTLS()
				}.getOrElse {
					logger.error(it) { "TLS upgrade failed for ${address.url}" }
					state.mutate { phase = ConnectionPhase.Failed }
					runCatching { transport?.close() }
					closed.complete(CloseReason.IoError(it))
					return
				}
		}
		val connect =
			runCatching { buildConnectOp(info) }
				.getOrElse {
					logger.error(it) { "failed to prepare CONNECT for ${address.url}" }
					state.mutate { phase = ConnectionPhase.Failed }
					transport?.close()
					closed.complete(CloseReason.HandshakeRejected)
					return
				}

		val commands = startWriter(requireNotNull(transport))

		runCatching {
			open(connect, commands)
			flushWriter()
		}.onFailure {
			logger.error(it) { "failed to send CONNECT to ${address.url}" }
			state.mutate { phase = ConnectionPhase.Failed }
			commands.close()
			runCatching { stopWriter() }
			runCatching { transport?.close() }
			if (!closed.isCompleted) {
				closed.complete(CloseReason.IoError(it))
			}
			return
		}

		startPingHeartbeat()
		val initialPong = CompletableDeferred<Unit>()

		readLoop =
			scope.launch {
				try {
					var out: ParsedOutput?

					while (!transport!!.incoming.isClosedForRead) {
						out = parser.parse(transport!!.incoming)
						// Once this connection closed the next one may already hold every subscription, so
						// nothing read after that is delivered; exactly one connection delivers at a time.
						if (closed.isCompleted) break

						if (out is MessageInternal) {
							val pending = pendingRequests.remove(out.sid)
							if (pending != null) {
								if (pending.continuation.isActive) {
									pending.continuation.resume(out)
								}
								continue
							}

							subscriptions[out.sid]?.emit(out)
							continue
						}

						if (out !is ServerOperation) {
							when (out) {
								Operation.Pong -> {
									state.value =
										state.value.copy(
											lastPongAt = Clock.System.now().toEpochMilliseconds(),
											rtt =
												rttMeasureStart
													?.let { Clock.System.now() - it }
													?.inWholeMicroseconds
													?.toDouble()
													?.let { it / 1000 },
										)
									rttMeasureStart = null
									initialPong.complete(Unit)
									outstandingPings = (outstandingPings - 1).coerceAtLeast(0)
								}

								Operation.Ping -> {
									send(Operation.Pong)
									state.value =
										state.value.copy(
											lastPingAt = Clock.System.now().toEpochMilliseconds(),
										)
								}

								is Operation.Err -> {
									val message = out.message
									logger.error { "received a protocol error response: $message" }
									if (message != null) {
										state.mutate { lastError = message }
									}
								}

								Operation.Ok -> {}
								Operation.Empty -> {
									runCatching { stopWriter() }
									transport?.close()
									closed.complete(CloseReason.ServerInitiatedClose)
								}

								else -> {
									logger.error { "idk: $out" }
								}
							}

							continue
						}

						if (out is ServerOperation.InfoOp) {
							serverInfo.emit(out)
							if (out.ldm == true) {
								enterLameDuckMode()
								break
							}
						}
					}
				} catch (_: CancellationException) {
				} catch (t: Throwable) {
					logger.error(t) { "read loop terminated by exception: ${t.message}" }
					if (!closed.isCompleted) {
						state.mutate { phase = ConnectionPhase.Failed }
						closed.complete(CloseReason.IoError(t))
					}
				} finally {
					runCatching { stopWriter() }
					runCatching { transport?.close() }
					if (!closed.isCompleted) {
						state.mutate { phase = ConnectionPhase.Closed }
						closed.complete(CloseReason.ServerInitiatedClose)
					}
				}
			}

		runCatching {
			rttMeasureStart = Clock.System.now()
			send(Operation.Ping)
			flushWriter()
		}.onFailure {
			if (!closed.isCompleted) {
				logger.error(it) { "failed to send initial PING to ${address.url}" }
				state.mutate { phase = ConnectionPhase.Failed }
				runCatching { stopWriter() }
				runCatching { transport?.close() }
				closed.complete(CloseReason.IoError(it))
			}
			return
		}

		val gotPong =
			select {
				initialPong.onAwait { true }
				closed.onAwait { false }
			}

		if (!gotPong) {
			return
		}
		state.mutate { phase = ConnectionPhase.Connected }
	}

	override suspend fun ping() {
		outstandingPings++
		rttMeasureStart = Clock.System.now()
		send(Operation.Ping)
	}

	override suspend fun flush() = flushWriter()

	override suspend fun drain(timeout: Duration) {
		withTimeoutOrNull(timeout) {
			subscriptions.forEach {
				it.value.close()
			}
		}
		flushWriter()
	}

	override suspend fun close() {
		val t = transport ?: return
		state.mutate {
			phase = ConnectionPhase.Closing
		}
		runCatching { withTimeoutOrNull(5_000) { flushWriter() } }
		stopWriter()
		t.close()
		state.mutate {
			phase = ConnectionPhase.Closed
		}
		if (!closed.isCompleted) {
			closed.complete(CloseReason.CleanClose)
		}
	}

	private suspend fun enterLameDuckMode() {
		logger.debug { "server ${address.url} entered lame duck mode" }
		state.mutate { phase = ConnectionPhase.LameDuck }
		if (!closed.isCompleted) {
			closed.complete(CloseReason.LameDuckMode)
		}
		runCatching { flushWriter() }
		runCatching { stopWriter() }
		runCatching { transport?.close() }
	}

	@OptIn(DelicateCoroutinesApi::class)
	private suspend fun flushWriter() {
		val commands = writerCommands ?: return
		if (commands.isClosedForSend) return
		val ack = CompletableDeferred<Unit>()
		writerJob?.invokeOnCompletion { cause ->
			if (!ack.isCompleted) {
				if (cause != null) {
					ack.completeExceptionally(cause)
				} else {
					ack.complete(Unit)
				}
			}
		}
		runCatching { commands.send(OutboundCommand.Flush(ack)) }
			.onFailure { return }
		ack.await()
	}

	/**
	 * Starts the writer for [transport] and returns its queue. [send] cannot reach the writer until
	 * [open] queued CONNECT and the subscriptions on it.
	 */
	private fun startWriter(transport: Transport): Channel<OutboundCommand> {
		val commands =
			Channel<OutboundCommand>(
				capacity = operationBufferCapacity,
				onBufferOverflow = BufferOverflow.SUSPEND,
			)
		val buffer = TransportWriteBuffer(transport, writeBufferLimitBytes)
		writerJob =
			scope.launch {
				try {
					while (isActive) {
						val first = commands.receiveCatching().getOrNull()
						if (first == null) {
							buffer.flush()
							break
						}
						handle(first, buffer)

						while (true) {
							val next = commands.tryReceive().getOrNull() ?: break
							handle(next, buffer)
						}

						buffer.flush()
					}
				} catch (_: CancellationException) {
					commands.close()
				} catch (t: Throwable) {
					commands.close(t)
					// Close the socket before reporting the failure, which opens the next connection: it
					// ends this connection's read loop, and the server drops the subscriptions on it, so
					// they do not deliver alongside the next connection that subscribes them again.
					runCatching { transport.close() }
						.onFailure { logger.debug(it) { "failed to close the transport after a write failed" } }
					if (!closed.isCompleted) {
						closed.complete(CloseReason.IoError(t))
					}
				} finally {
					runCatching { buffer.flush() }
						.onFailure { logger.debug(it) { "failed to flush outbound buffer" } }
					commands.close()
				}
			}
		return commands
	}

	private suspend inline fun handle(
		cmd: OutboundCommand,
		buffer: TransportWriteBuffer,
	) {
		when (cmd) {
			is OutboundCommand.Op -> parser.encode(cmd.op, buffer)
			is OutboundCommand.Flush -> {
				runCatching { buffer.flush() }
					.onSuccess { cmd.ack.complete(Unit) }
					.onFailure {
						cmd.ack.completeExceptionally(it)
						throw it
					}
			}
		}
	}

	private fun startPingHeartbeat() {
		val interval = pingInterval ?: return
		if (pingHeartbeatJob?.isActive == true) return
		pingHeartbeatJob =
			scope.launch {
				while (isActive && !closed.isCompleted) {
					delay(interval)
					if (closed.isCompleted) return@launch
					val current = outstandingPings
					if (current >= maxPingsOut) {
						logger.error { "$current outstanding PING(s) exceeds maxPingsOut=$maxPingsOut; closing stale connection" }
						if (!closed.isCompleted) {
							closed.complete(CloseReason.IoError(StaleConnectionException(current)))
						}
						runCatching { transport?.close() }
						return@launch
					}
					runCatching { ping() }
						.onFailure { logger.debug(it) { "heartbeat ping failed" } }
				}
			}
	}

	private suspend fun stopWriter() {
		writerCommands?.close()
		writerCommands = null
		writerJob?.cancel()
		writerJob?.join()
		writerJob = null
	}

	private inline fun MutableStateFlow<ConnectionState>.mutate(block: ConnectionState.() -> Unit) {
		this@mutate.update {
			it.copy().apply(block)
		}
		logger.debug { "Connection state change: ${this.value}" }
	}
}

private sealed interface OutboundCommand {
	@JvmInline
	value class Op(
		val op: ClientOperation,
	) : OutboundCommand

	@JvmInline
	value class Flush(
		val ack: CompletableDeferred<Unit>,
	) : OutboundCommand
}
