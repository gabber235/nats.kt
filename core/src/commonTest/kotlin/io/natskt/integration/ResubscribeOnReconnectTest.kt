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
import io.natskt.api.ConnectionPhase
import io.natskt.api.Subscription
import io.natskt.client.NatsServerAddress
import io.natskt.client.SocketKeepAliveConfig
import io.natskt.client.TlsConfig
import io.natskt.client.transport.TcpTransport
import io.natskt.client.transport.Transport
import io.natskt.client.transport.TransportFactory
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.io.readByteArray
import kotlin.coroutines.CoroutineContext
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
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
}

/**
 * Stops the server a client uses, which moves it to the other server of the pair. New connections
 * wait until [end], so what a test does between [begin] and [end] happens before the client reconnects.
 */
internal class Outage(
	private val client: ApiNatsClient,
	private val servers: List<RemoteNatsServer>,
	private val wire: WireLog,
) {
	private var stopped: RemoteNatsServer? = null

	/** Holds new connections, stops the server the client is connected to, and waits until the client notices. */
	suspend fun begin() {
		if (stopped != null) return
		wire.connectsAllowed.value = false
		val port = client.serverInfo.value!!.port
		val current = servers.first { it.uri.endsWith(":$port") }
		stopped = current
		current.closeAsync()
		withTimeout(10.seconds) { client.connectionState.first { it.phase != ConnectionPhase.Connected } }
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
private fun withFailover(block: suspend CoroutineScope.(ApiNatsClient, WireLog, Outage) -> Unit) =
	RemoteNatsHarness.runBlocking(enableJetStream = false) { first ->
		RemoteNatsHarness.withServer(enableJetStream = false) { second ->
			val clientScope = CoroutineScope(SupervisorJob() + Dispatchers.Default + CoroutineExceptionHandler { _, _ -> })
			val wire = WireLog()
			val client =
				NatsClient {
					servers = listOf(first.uri, second.uri)
					reconnectDebounce = 500.milliseconds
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

private fun CoroutineScope.collect(subscription: Subscription): Channel<String> {
	val received = Channel<String>(Channel.UNLIMITED)
	launch { subscription.messages.collect { received.send(it.data!!.decodeToString()) } }
	return received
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

	private val lines = MutableStateFlow<List<Line>>(emptyList())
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
