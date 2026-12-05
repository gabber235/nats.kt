@file:OptIn(InternalNatsApi::class)

package io.natskt.integration

import harness.RemoteNatsHarness
import harness.runBlocking
import io.natskt.NatsClient
import io.natskt.api.ConnectionClosedException
import io.natskt.api.ConnectionPhase
import io.natskt.api.internal.InternalNatsApi
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * Between connections a subscribe is registered and subscribed once the client reconnects. On a
 * client that closed for good no connection follows, so an eager subscribe fails, and a caller that
 * retries it must not leave a subscription behind for each attempt.
 */
class SubscribeOnClosedClientTest {
	@Test
	fun `eager subscribes on a closed client fail and leave no subscription behind`() =
		RemoteNatsHarness.runBlocking { server ->
			val clientScope = CoroutineScope(SupervisorJob() + Dispatchers.Default + CoroutineExceptionHandler { _, _ -> })
			val client =
				NatsClient {
					this.server = server.uri
					connectTimeout = 2.seconds
					scope = clientScope
				}
			try {
				client.connect().getOrThrow()
				val before = client.subscriptions.keys.toSet()

				// The client runs in a scope it does not own, so its coroutines keep running after this.
				client.disconnect()

				var failed = 0
				repeat(ATTEMPTS) {
					val outcome = runCatching { withTimeout(2.seconds) { client.subscribe("outage.subject", eager = true) } }
					if (outcome.isFailure) failed++
					delay(100.milliseconds)
				}

				assertEquals(ATTEMPTS, failed, "every subscribe on the closed client fails")
				assertEquals(emptySet(), client.subscriptions.keys - before, "subscriptions left by failed subscribes")
			} finally {
				clientScope.cancel()
			}
		}

	@Test
	fun `subscriptions fail once the client runs out of reconnects`() =
		RemoteNatsHarness.runBlocking { server ->
			val clientScope = CoroutineScope(SupervisorJob() + Dispatchers.Default + CoroutineExceptionHandler { _, _ -> })
			val client =
				NatsClient {
					this.server = server.uri
					connectTimeout = 2.seconds
					maxReconnects = 2
					reconnectDebounce = 1.seconds
					scope = clientScope
				}
			try {
				client.connect().getOrThrow()
				val before = client.subscribe("outage.before", replayBuffer = 0, unsubscribeOnLastCollector = false)

				server.closeAsync()
				withTimeout(10.seconds) { client.connectionState.first { it.phase != ConnectionPhase.Connected } }
				val during = client.subscribe("outage.during", replayBuffer = 0, unsubscribeOnLastCollector = false)

				for ((name, subscription) in listOf("before" to before, "during" to during)) {
					val outcome = withTimeoutOrNull(20.seconds) { runCatching { subscription.messages.collect { } } }
					assertNotNull(outcome, "the subscription made $name the outage ends once the client gives up")
					assertIs<ConnectionClosedException>(outcome.exceptionOrNull(), "why the subscription made $name the outage ended")
				}
				assertEquals(emptySet(), client.subscriptions.keys, "subscriptions left once the client gave up")
			} finally {
				clientScope.cancel()
			}
		}

	@Test
	fun `a collector ends when a client that owns its scope disconnects during an outage`() =
		RemoteNatsHarness.runBlocking { server ->
			// No scope given, so the client owns its scope and cancels it on disconnect.
			val client =
				NatsClient {
					this.server = server.uri
					connectTimeout = 2.seconds
					reconnectDebounce = 1.seconds
				}
			client.connect().getOrThrow()
			val subscription = client.subscribe("outage.owned", replayBuffer = 0, unsubscribeOnLastCollector = false)
			// The collector runs in the test's scope, which the client's cancelled scope does not end.
			val collector = async { runCatching { subscription.messages.collect { } } }
			withTimeout(5.seconds) { subscription.collectors.first { it > 0 } }

			server.closeAsync()
			// A reconnect attempt failed, so the client waits between attempts with no socket to close.
			withTimeout(10.seconds) { client.connectionState.first { it.phase == ConnectionPhase.Failed } }
			client.disconnect()

			val outcome = withTimeoutOrNull(10.seconds) { collector.await() }
			assertNotNull(outcome, "the collector ends once the client disconnected")
			assertIs<ConnectionClosedException>(outcome.exceptionOrNull(), "why the collector ended")
		}
}

private const val ATTEMPTS = 10
