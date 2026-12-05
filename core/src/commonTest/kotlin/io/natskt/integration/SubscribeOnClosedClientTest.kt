package io.natskt.integration

import harness.RemoteNatsHarness
import harness.runBlocking
import io.natskt.NatsClient
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals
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
}

private const val ATTEMPTS = 10
