package io.natskt.integration

import harness.RemoteNatsHarness
import harness.runBlocking
import io.natskt.NatsClient
import io.natskt.api.ConnectionPhase
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * A caller that retries an eager subscribe while the server is away, as a JetStream reply inbox
 * renewal does every second, must not leave a subscription behind for each attempt.
 */
class SubscribeDuringOutageTest {
	@Test
	fun `eager subscribes that fail during an outage leave no subscription behind`() =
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

				server.closeAsync()
				withTimeout(10.seconds) { client.connectionState.first { it.phase != ConnectionPhase.Connected } }

				var failed = 0
				repeat(ATTEMPTS) {
					val outcome = runCatching { withTimeout(2.seconds) { client.subscribe("outage.subject", eager = true) } }
					if (outcome.isFailure) failed++
					delay(100.milliseconds)
				}

				assertEquals(ATTEMPTS, failed, "every subscribe during the outage fails")
				assertEquals(emptySet(), client.subscriptions.keys - before, "subscriptions left by failed subscribes")
			} finally {
				clientScope.cancel()
			}
		}
}

private const val ATTEMPTS = 10
