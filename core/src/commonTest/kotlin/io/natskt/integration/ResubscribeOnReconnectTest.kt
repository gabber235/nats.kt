package io.natskt.integration

import harness.RemoteNatsHarness
import harness.RemoteNatsServer
import harness.runBlocking
import io.ktor.utils.io.ByteChannel
import io.ktor.utils.io.ByteReadChannel
import io.ktor.utils.io.ByteWriteChannel
import io.ktor.utils.io.readBuffer
import io.ktor.utils.io.writeFully
import io.natskt.NatsClient
import io.natskt.api.ConnectionClosedException
import io.natskt.api.ConnectionPhase
import io.natskt.api.Message
import io.natskt.api.Subscription
import io.natskt.api.internal.InternalNatsApi
import io.natskt.client.NatsClientImpl
import io.natskt.client.NatsServerAddress
import io.natskt.client.SocketKeepAliveConfig
import io.natskt.client.TlsConfig
import io.natskt.client.connection.ProtocolEngineImpl
import io.natskt.client.transport.TcpTransport
import io.natskt.client.transport.Transport
import io.natskt.client.transport.TransportFactory
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.coroutines.yield
import kotlinx.io.IOException
import kotlinx.io.readByteArray
import kotlin.coroutines.CoroutineContext
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import io.natskt.api.NatsClient as ApiNatsClient

/**
 * The server forgets a client's subscriptions when its connection ends. After a reconnect the client
 * subscribes every active subscription again before it reports itself connected, so none stalls
 * silently. The tests reconnect by stopping the server the client uses, which moves it to a second one.
 */
class ResubscribeOnReconnectTest {
	@Test
	fun `a subscription receives messages published after the client reconnects`() =
		withFailover { client, _, outage ->
			val subscription = client.subscribe("resub.plain", replayBuffer = 0, unsubscribeOnLastCollector = false)
			val received = collect(subscription)

			val survivor = outage.end()

			publishFrom(survivor, "resub.plain", "after")
			assertEquals("after", withTimeoutOrNull(5.seconds) { received.receive() }, "message published after the reconnect")
		}

	@Test
	fun `a subscription made during the outage is subscribed once`() =
		withFailover { client, wire, outage ->
			outage.begin()
			val subscription = client.subscribe("resub.during", replayBuffer = 0, unsubscribeOnLastCollector = false)
			assertTrue(client.connectionState.value.phase != ConnectionPhase.Connected, "the subscription was made during the outage")
			val received = collect(subscription)

			val survivor = outage.end()

			publishFrom(survivor, "resub.during", "after")
			assertEquals("after", withTimeoutOrNull(5.seconds) { received.receive() }, "message published after the reconnect")
			assertEquals(1, wire.subscribes(subscription.sid).size, "SUB lines for the subscription: ${wire.subscribes(subscription.sid)}")
		}

	@Test
	fun `a subscription unsubscribed during the outage is not subscribed again while an active one is`() =
		withFailover { client, wire, outage ->
			val kept = client.subscribe("resub.kept", replayBuffer = 0, unsubscribeOnLastCollector = false)
			val dropped = client.subscribe("resub.dropped", replayBuffer = 0, unsubscribeOnLastCollector = false)
			val connectionsBefore = wire.connections()

			outage.begin()
			assertTrue(client.connectionState.value.phase != ConnectionPhase.Connected, "the unsubscribe happens during the outage")
			dropped.unsubscribe()
			outage.end()

			val after = wire.since(connectionsBefore)
			assertEquals(1, after.count { it.isSubscribe(kept.sid) }, "SUB lines for the active subscription after the reconnect: $after")
			assertEquals(0, after.count { it.isSubscribe(dropped.sid) }, "SUB lines for the unsubscribed one after the reconnect: $after")
		}

	@Test
	fun `a subscription limited to a number of messages keeps its remaining limit after the client reconnects`() =
		withFailover { client, wire, outage ->
			val limited = client.subscribe("resub.limited", replayBuffer = 0, unsubscribeOnLastCollector = false)
			val received = collect(limited)
			limited.unsubscribe(after = 5)
			repeat(2) { client.publish("resub.limited", "before$it".encodeToByteArray()) }
			client.flush()
			repeat(2) { assertTrue(withTimeoutOrNull(5.seconds) { received.receive() } != null, "message before the outage") }
			val connectionsBefore = wire.connections()

			outage.end()

			val after = wire.since(connectionsBefore).map { it.text }
			val subscribed = after.indexOfFirst { it == "SUB resub.limited ${limited.sid}" }
			assertTrue(subscribed >= 0, "SUB for the limited subscription after the reconnect: $after")
			assertEquals("UNSUB ${limited.sid} 3", after.getOrNull(subscribed + 1), "the remaining limit follows the SUB: $after")
		}

	@Test
	fun `the subscriptions sent again go out before the PING whose PONG marks the new connection connected`() =
		withFailover { client, wire, outage ->
			val subscriptions = (1..3).map { client.subscribe("resub.ordered.$it", replayBuffer = 0, unsubscribeOnLastCollector = false) }
			val connectionsBefore = wire.connections()

			outage.end()

			val lines = wire.firstConnectionAfter(connectionsBefore)
			val ping = lines.indexOfFirst { it.text == "PING" }
			assertTrue(ping >= 0, "PING on the new connection: $lines")
			for (subscription in subscriptions) {
				val subscribed = lines.indexOfFirst { it.isSubscribe(subscription.sid) }
				assertTrue(subscribed in 0 until ping, "SUB for ${subscription.sid} ahead of the PING: $lines")
			}
		}

	@Test
	fun `nothing goes out ahead of CONNECT or of the subscriptions sent again on a new connection`() =
		withFailover { client, wire, outage ->
			repeat(200) { client.subscribe("resub.many.$it", replayBuffer = 0, unsubscribeOnLastCollector = false) }
			val connectionsBefore = wire.connections()

			outage.begin()
			// Publishes all through the outage, so one is ready the moment the new connection can take it.
			val publisher =
				launch {
					while (isActive) {
						runCatching { client.publish("resub.noise", null) }
						yield()
					}
				}
			outage.end()
			publisher.cancel()

			val lines = wire.firstConnectionAfter(connectionsBefore).map { it.text }
			assertTrue(lines.first().startsWith("CONNECT "), "CONNECT opens the new connection: ${lines.take(5)}")
			val lastSubscribe = lines.indexOfLast { it.startsWith("SUB resub.many.") }
			val firstPublish = lines.indexOfFirst { it.startsWith("PUB ") }
			assertTrue(firstPublish == -1 || firstPublish > lastSubscribe, "first PUB at $firstPublish, last resent SUB at $lastSubscribe")
		}

	@Test
	fun `a subscription made after a write failed is subscribed on the next connection`() =
		withFailover(reconnectDebounce = 2.seconds) { client, wire, outage ->
			val broken = wire.connections()
			wire.failWritesOn.value = broken
			// The first write that fails closes the writer, so a later send finds the connection closed.
			withTimeout(5.seconds) {
				while (runCatching { client.publish("resub.trigger", null) }.isSuccess) delay(20.milliseconds)
			}

			val subscription = client.subscribe("resub.after-write-failure", replayBuffer = 0, unsubscribeOnLastCollector = false)
			val received = collect(subscription)

			withTimeout(20.seconds) { wire.lines.first { lines -> lines.any { it.connection > broken && it.isSubscribe(subscription.sid) } } }
			withTimeout(10.seconds) { client.connectionState.first { it.phase == ConnectionPhase.Connected } }
			publishFrom(outage.serverInUse(), "resub.after-write-failure", "after")
			assertEquals("after", withTimeoutOrNull(5.seconds) { received.receive() }, "message published after the reconnect")
		}

	@Test
	fun `a subscription receives each message once after a write failed and the client reconnected`() =
		withFailover { client, wire, outage ->
			val subscription = client.subscribe("resub.once", replayBuffer = 0, unsubscribeOnLastCollector = false)
			val received = collect(subscription)
			val broken = wire.connections()
			val brokenEngine = (client as NatsClientImpl).connectionManager.current.value as ProtocolEngineImpl

			wire.failWritesOn.value = broken
			withTimeout(5.seconds) {
				while (runCatching { client.publish("resub.trigger", null) }.isSuccess) delay(20.milliseconds)
			}
			withTimeout(20.seconds) {
				client.connectionState.first { it.phase == ConnectionPhase.Connected && wire.connections() > broken }
			}

			// Each message goes to both servers, so a connection left open on either delivers a second copy.
			val sent = (1..5).map { "once$it" }
			for (message in sent) outage.servers.forEach { publishFrom(it, "resub.once", message) }
			val delivered = mutableListOf<String>()
			while (true) delivered += withTimeoutOrNull(1.seconds) { received.receive() } ?: break

			assertEquals(sent, delivered, "messages the subscription received after the reconnect")
			assertTrue(brokenEngine.readLoop?.isCompleted == true, "the read loop of the connection whose write failed ended")
		}

	@Test
	fun `closing a client after it recovered from a failure does not report that failure`() =
		withFailover { client, wire, _ ->
			val subscription = client.subscribe("resub.recovered", replayBuffer = 0, unsubscribeOnLastCollector = false)
			val broken = wire.connections()
			wire.failWritesOn.value = broken
			withTimeout(5.seconds) {
				while (runCatching { client.publish("resub.trigger", null) }.isSuccess) delay(20.milliseconds)
			}
			withTimeout(20.seconds) {
				client.connectionState.first { it.phase == ConnectionPhase.Connected && wire.connections() > broken }
			}

			client.disconnect()

			val outcome = withTimeoutOrNull(10.seconds) { runCatching { subscription.messages.collect { } } }
			assertNotNull(outcome, "the subscription ends once the client disconnected")
			val error = assertIs<ConnectionClosedException>(outcome.exceptionOrNull(), "why the subscription ended")
			val causes = generateSequence(error.cause) { it.cause }.toList()
			assertTrue(causes.none { it is IOException }, "a disconnect after the client recovered reports the failure it recovered from: $causes")
		}

	@Test
	fun `a round trip fails with its connection and a fresh one reaches the next server`() =
		withFailover { client, wire, _ ->
			val broken = wire.connections()
			wire.failWritesOn.value = broken
			val failure = withTimeout(5.seconds) { runCatching { client.roundTrip() }.exceptionOrNull() }
			assertIs<ConnectionClosedException>(failure)
			withTimeout(20.seconds) {
				client.connectionState.first { it.phase == ConnectionPhase.Connected && wire.connections() > broken }
				client.roundTrip()
			}
			assertEquals(2, wire.since(broken).count { it.text == "PING" }, "one handshake and one fresh request")
		}

	@Test
	fun `requests leave no record of their subscription on the connection`() =
		withFailover { client, _, _ ->
			val responder = client.subscribe("resub.echo", replayBuffer = 0, unsubscribeOnLastCollector = false)
			collectAttached(responder) { client.publish(it.replyTo!!, it.data) }

			repeat(300) { client.request("resub.echo", "ping".encodeToByteArray()) }

			val engine = (client as NatsClientImpl).connectionManager.current.value as ProtocolEngineImpl
			assertTrue(engine.subscribed.size <= 1, "sids the connection still records after 300 requests: ${engine.subscribed.size}")
		}
}

/**
 * Stops the server a client uses, which moves it to the other server of the pair. New connections
 * wait until [end], so what a test does between [begin] and [end] happens before the client reconnects.
 */
internal class Outage(
	private val client: ApiNatsClient,
	val servers: List<RemoteNatsServer>,
	private val wire: WireLog,
) {
	private var stopped: RemoteNatsServer? = null

	/** Holds new connections, stops the server the client is connected to, and waits until the client notices. */
	suspend fun begin() {
		if (stopped != null) return
		wire.connectsAllowed.value = false
		val current = serverInUse()
		stopped = current
		current.close()
		withTimeout(10.seconds) { client.connectionState.first { it.phase != ConnectionPhase.Connected } }
	}

	/** The server the client is connected to now. */
	fun serverInUse(): RemoteNatsServer {
		val port = client.serverInfo.value!!.port
		return servers.first { it.uri.endsWith(":$port") }
	}

	/** Lets the client connect again, waits until it is connected to the server that still runs, and returns that server. */
	suspend fun end(): RemoteNatsServer {
		begin()
		wire.connectsAllowed.value = true
		val survivor = servers.first { it !== stopped }
		withTimeout(20.seconds) {
			client.connectionState.first {
				it.phase == ConnectionPhase.Connected && client.serverInfo.value
					?.port
					?.let { port -> survivor.uri.endsWith(":$port") } == true
			}
		}
		return survivor
	}
}

/** Runs [block] with a client that knows two servers and records what it writes on each connection. */
private fun withFailover(
	reconnectDebounce: Duration = 500.milliseconds,
	block: suspend CoroutineScope.(ApiNatsClient, WireLog, Outage) -> Unit,
) = RemoteNatsHarness.runBlocking { first ->
	RemoteNatsHarness.withServer { second ->
		val clientScope = CoroutineScope(SupervisorJob() + Dispatchers.Default + CoroutineExceptionHandler { _, _ -> })
		val wire = WireLog()
		val client =
			NatsClient {
				servers = listOf(first.uri, second.uri)
				this.reconnectDebounce = reconnectDebounce
				connectTimeout = 5.seconds
				transport = RecordingTransportFactory(wire)
				scope = clientScope
			}
		try {
			client.connect().getOrThrow()
			// Collectors run in the client's scope, so they end with it.
			clientScope.block(client, wire, Outage(client, listOf(first, second), wire))
		} finally {
			clientScope.cancel()
		}
	}
}

private suspend fun CoroutineScope.collect(subscription: Subscription): Channel<String> {
	val received = Channel<String>(Channel.UNLIMITED)
	collectAttached(subscription) { received.send(it.data!!.decodeToString()) }
	return received
}

/** Returns once the collector is attached: without a replay, a message that arrives earlier is dropped. */
@OptIn(InternalNatsApi::class)
private suspend fun CoroutineScope.collectAttached(
	subscription: Subscription,
	action: suspend (Message) -> Unit,
) {
	launch { subscription.messages.collect(action) }
	withTimeout(5.seconds) { subscription.collectors.first { it > 0 } }
}

private suspend fun publishFrom(
	server: RemoteNatsServer,
	subject: String,
	message: String,
) {
	val publisher = NatsClient { this.server = server.uri }
	publisher.connect().getOrThrow()
	try {
		publisher.publish(subject, message.encodeToByteArray())
		publisher.flush()
	} finally {
		publisher.disconnect()
	}
}

/** The protocol lines a client wrote, tagged with the connection they went out on. */
internal class WireLog {
	data class Line(
		val connection: Int,
		val text: String,
	) {
		fun isSubscribe(sid: String): Boolean = text.startsWith("SUB ") && text.trim().split(' ').last() == sid
	}

	/** While false, a new connection waits before it opens its socket. */
	val connectsAllowed = MutableStateFlow(true)

	/** While it names a connection, every write on that connection fails as if its socket broke. */
	val failWritesOn = MutableStateFlow<Int?>(null)

	val lines = MutableStateFlow<List<Line>>(emptyList())
	private val opened = MutableStateFlow(0)

	fun open(): Int {
		opened.update { it + 1 }
		return opened.value
	}

	fun record(
		connection: Int,
		bytes: ByteArray,
	) {
		val text = bytes.decodeToString().split("\r\n").filter { it.isNotEmpty() }
		lines.update { it + text.map { line -> Line(connection, line) } }
	}

	fun connections(): Int = opened.value

	fun since(connection: Int): List<Line> = lines.value.filter { it.connection > connection }

	/** The lines of the first connection opened after [connection]. */
	fun firstConnectionAfter(connection: Int): List<Line> = lines.value.filter { it.connection == connection + 1 }

	fun subscribes(sid: String): List<Line> = lines.value.filter { it.isSubscribe(sid) }
}

private class RecordingTransportFactory(
	private val wire: WireLog,
) : TransportFactory {
	override suspend fun connect(
		address: NatsServerAddress,
		context: CoroutineContext,
		tlsConfig: TlsConfig,
		socketKeepAlive: SocketKeepAliveConfig?,
	): Transport {
		wire.connectsAllowed.first { it }
		return RecordingTransport(TcpTransport.connect(address, context, tlsConfig, socketKeepAlive), wire, wire.open())
	}
}

private class RecordingTransport(
	private val inner: Transport,
	private val wire: WireLog,
	private val connection: Int,
) : Transport,
	CoroutineScope by inner {
	override val isClosed: Boolean get() = inner.isClosed
	override val incoming: ByteReadChannel get() = inner.incoming

	override suspend fun close() = inner.close()

	override suspend fun upgradeTLS(): Transport = RecordingTransport(inner.upgradeTLS(), wire, connection)

	override suspend fun write(block: suspend (ByteWriteChannel) -> Unit) {
		if (wire.failWritesOn.value == connection) throw IOException("the write side of connection $connection broke")
		val buffer = ByteChannel(autoFlush = true)
		block(buffer)
		buffer.flush()
		buffer.close()
		val bytes = buffer.readBuffer().readByteArray()
		wire.record(connection, bytes)
		inner.write { it.writeFully(bytes) }
	}

	override suspend fun flush() = inner.flush()
}
