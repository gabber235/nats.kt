@file:OptIn(ExperimentalCoroutinesApi::class)

package io.natskt.client.connection

import io.ktor.http.Url
import io.ktor.util.collections.ConcurrentMap
import io.ktor.utils.io.ByteChannel
import io.ktor.utils.io.ByteReadChannel
import io.ktor.utils.io.ByteWriteChannel
import io.ktor.utils.io.readByte
import io.ktor.utils.io.readRemaining
import io.ktor.utils.io.writeByte
import io.natskt.api.CloseReason
import io.natskt.api.ConnectionClosedException
import io.natskt.api.StaleConnectionException
import io.natskt.api.internal.OperationEncodeBuffer
import io.natskt.api.internal.OperationSerializer
import io.natskt.client.NatsServerAddress
import io.natskt.client.transport.Transport
import io.natskt.client.transport.TransportFactory
import io.natskt.internal.ClientOperation
import io.natskt.internal.Operation
import io.natskt.internal.ParsedOutput
import io.natskt.internal.PendingRequest
import io.natskt.internal.ServerOperation
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.io.readByteArray
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertTrue
import kotlin.test.fail
import kotlin.time.Clock
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Instant

class ProtocolEngineImplWriterTest {
	private val queueCapacity = 32

	@Test
	fun `writer batches drained ops into a single flush`() =
		runTest {
			val transport = RecordingTransport(coroutineContext)
			val engine =
				engine(
					serializer = BatchingSerializer(),
					transportFactory = RecordingTransportFactory(transport),
					scope = this,
				)

			engine.start()
			val handshakeFlushes = transport.flushCount

			engine.send(
				ClientOperation.PubOp(
					subject = "s1",
					replyTo = null,
					payload = "a".encodeToByteArray(),
				),
			)
			engine.send(
				ClientOperation.PubOp(
					subject = "s2",
					replyTo = null,
					payload = "b".encodeToByteArray(),
				),
			)
			runCurrent()

			assertEquals(handshakeFlushes + 1, transport.flushCount, "drain should produce a single flush")
			val payloadWrites = transport.writes.lastOrNull() ?: fail("expected buffered writes")
			assertContentEquals("PUB s1 1\r\na\r\nPUB s2 1\r\nb\r\n".encodeToByteArray(), payloadWrites)

			engine.close()
		}

	@Test
	fun `writer encodes utf8 data`() =
		runTest {
			val transport = RecordingTransport(coroutineContext)
			val utf8Line = "utf8-\u00b5\u96ea\ud83d\ude00"
			val engine =
				engine(
					serializer = Utf8Serializer(utf8Line),
					transportFactory = RecordingTransportFactory(transport),
					scope = this,
					writeBufferLimitBytes = 4,
				)

			engine.start()
			engine.close()
			runCurrent()

			val written = transport.writes.fold(ByteArray(0)) { acc, bytes -> acc + bytes }
			assertContentEquals("$utf8Line\r\n".encodeToByteArray(), written)
		}

	@Test
	fun `two round trips finish even when both timing samples are identical`() =
		runTest {
			val transport = RecordingTransport(coroutineContext)
			val engine = engine(BatchingSerializer(), RecordingTransportFactory(transport), this)
			engine.start()
			val connected = engine.state.value.copy()
			repeat(2) {
				val trip = async { engine.roundTrip() }
				runCurrent()
				assertFalse(trip.isCompleted)
				transport.pong()
				runCurrent()
				assertTrue(trip.isCompleted)
				trip.await()
				assertEquals(connected, engine.state.value)
			}
			engine.close()
		}

	@Test
	fun `a manual ping and a cancelled caller keep their places before the next replies`() =
		runTest {
			val transport = RecordingTransport(coroutineContext)
			val engine = engine(BatchingSerializer(), RecordingTransportFactory(transport), this)
			engine.start()
			engine.ping()
			val abandoned = async { engine.roundTrip() }
			val first = async { engine.roundTrip() }
			val second = async { engine.roundTrip() }
			runCurrent()
			abandoned.cancel()
			repeat(2) {
				transport.pong()
				runCurrent()
				assertFalse(first.isCompleted)
				assertFalse(second.isCompleted)
			}
			transport.pong()
			runCurrent()
			assertTrue(first.isCompleted)
			first.await()
			assertFalse(second.isCompleted)
			transport.pong()
			second.await()
			engine.close()
		}

	@Test
	fun `closing a connection fails its outstanding round trips`() =
		runTest {
			val transport = RecordingTransport(coroutineContext)
			val engine = engine(BatchingSerializer(), RecordingTransportFactory(transport), this)
			engine.start()
			val waiting = async { assertFailsWith<ConnectionClosedException> { engine.roundTrip() } }
			runCurrent()
			assertFalse(waiting.isCompleted)
			engine.close()
			waiting.await()
			assertFailsWith<ConnectionClosedException> { engine.roundTrip() }
		}

	@Test
	fun `requests crossing a heartbeat tick do not make a healthy connection stale`() =
		runTest {
			val transport = RecordingTransport(coroutineContext)
			val engine = engine(BatchingSerializer(), RecordingTransportFactory(transport), backgroundScope, pingInterval = 1.seconds)
			engine.start()
			val callers = List(2) { async { runCatching { engine.roundTrip() } } }
			advanceTimeBy(1.seconds)
			runCurrent()
			assertFalse(engine.closed.isCompleted)
			repeat(2) { transport.pong() }
			callers.forEach { it.await().getOrThrow() }
			val next = async { engine.roundTrip() }
			runCurrent()
			transport.pong() // The heartbeat came before the next request.
			runCurrent()
			assertFalse(next.isCompleted)
			transport.pong()
			next.await()
			engine.close()
		}

	@Test
	fun `the heartbeat still detects a stalled writer with a full queue`() =
		runTest {
			val transport = RecordingTransport(coroutineContext)
			val engine = engine(BatchingSerializer(), RecordingTransportFactory(transport), backgroundScope, pingInterval = 1.seconds)
			engine.start()
			transport.stall = CompletableDeferred()
			engine.ping()
			runCurrent()
			repeat(queueCapacity) { engine.ping() }
			val blocked = async { assertFailsWith<ConnectionClosedException> { engine.roundTrip() } }
			advanceTimeBy(3.seconds)
			runCurrent()
			assertTrue(engine.closed.isCompleted)
			assertIs<StaleConnectionException>(assertIs<CloseReason.IoError>(engine.closed.await()).cause)
			blocked.await()
		}

	private fun engine(
		serializer: OperationSerializer,
		transportFactory: TransportFactory,
		scope: CoroutineScope,
		writeBufferLimitBytes: Int = 1024,
		pingInterval: Duration? = null,
	): ProtocolEngineImpl =
		ProtocolEngineImpl(
			transportFactory = transportFactory,
			address = NatsServerAddress(Url("nats://localhost:4222")),
			parser = serializer,
			subscriptions = emptyMap(),
			pendingRequests = ConcurrentMap<String, PendingRequest>(),
			serverInfo = MutableStateFlow(null),
			credentials = null,
			name = null,
			tlsRequired = false,
			tlsConfig = io.natskt.client.TlsConfig.Default,
			socketKeepAlive = null,
			pingInterval = pingInterval,
			maxPingsOut = 2,
			noResponders = true,
			echo = false,
			supportUtf8Subjects = false,
			operationBufferCapacity = queueCapacity,
			writeBufferLimitBytes = writeBufferLimitBytes,
			scope = scope,
			clock =
				object : Clock {
					override fun now() = Instant.fromEpochMilliseconds(42)
				},
		)

	private fun defaultInfo(): ServerOperation.InfoOp =
		ServerOperation.InfoOp(
			serverId = "test",
			serverName = "srv",
			version = "1",
			go = "go",
			host = "localhost",
			port = 4222,
			headers = true,
			maxPayload = 1024,
			proto = 1,
			clientId = null,
			authRequired = true,
			tlsRequired = null,
			tlsVerify = null,
			tlsAvailable = null,
			connectUrls = null,
			wsConnectUrls = null,
			ldm = null,
			gitCommit = null,
			jetstream = null,
			ip = null,
			clientIp = null,
			nonce = null,
			cluster = null,
			domain = null,
			xkey = null,
		)

	private inner class BatchingSerializer : OperationSerializer {
		private val handshake = ArrayDeque<ParsedOutput>(listOf(defaultInfo(), Operation.Pong))

		override suspend fun parse(channel: ByteReadChannel): ParsedOutput {
			handshake.removeFirstOrNull()?.let { return it }
			if (!channel.awaitContent()) return Operation.Empty
			channel.readByte()
			return Operation.Pong
		}

		override suspend fun encode(
			op: ClientOperation,
			buffer: OperationEncodeBuffer,
		) {
			when (op) {
				is ClientOperation.ConnectOp -> buffer.writeUtf8("CONNECT")
				is ClientOperation.PubOp -> {
					buffer.writeUtf8("PUB ${op.subject} ${op.payload?.size ?: 0}")
					buffer.writeCrLf()
					op.payload?.let { buffer.writeBytes(it) }
				}
				else -> buffer.writeUtf8(op.toString())
			}
			buffer.writeCrLf()
		}
	}

	private inner class Utf8Serializer(
		private val line: String,
	) : OperationSerializer {
		private val handshake = ArrayDeque<ParsedOutput>(listOf(defaultInfo(), Operation.Pong))

		override suspend fun parse(channel: ByteReadChannel): ParsedOutput {
			handshake.removeFirstOrNull()?.let { return it }
			while (true) {
				if (!channel.awaitContent()) return Operation.Empty
			}
		}

		override suspend fun encode(
			op: ClientOperation,
			buffer: OperationEncodeBuffer,
		) {
			if (op !is ClientOperation.ConnectOp) return
			buffer.writeUtf8(line)
			buffer.writeCrLf()
		}
	}

	private class RecordingTransportFactory(
		private val transport: RecordingTransport,
	) : TransportFactory {
		override suspend fun connect(
			address: NatsServerAddress,
			context: CoroutineContext,
			tlsConfig: io.natskt.client.TlsConfig,
			socketKeepAlive: io.natskt.client.SocketKeepAliveConfig?,
		): Transport = transport
	}

	private class RecordingTransport(
		override val coroutineContext: CoroutineContext = EmptyCoroutineContext,
	) : Transport {
		private val incomingChannel = ByteChannel(autoFlush = true)

		suspend fun pong() = incomingChannel.writeByte(1)

		var stall: CompletableDeferred<Unit>? = null
		val writes = mutableListOf<ByteArray>()
		var flushCount = 0
		private var closed = false

		override val isClosed: Boolean
			get() = closed

		override val incoming: ByteReadChannel
			get() = incomingChannel

		override suspend fun close() {
			closed = true
			incomingChannel.close()
		}

		override suspend fun upgradeTLS(): Transport = this

		override suspend fun write(block: suspend (ByteWriteChannel) -> Unit) {
			stall?.await()
			val channel = ByteChannel(autoFlush = true)
			block(channel)
			channel.flush()
			channel.close()
			writes.add(channel.readRemaining().readByteArray())
		}

		override suspend fun flush() {
			flushCount++
		}
	}
}
