package io.natskt.jetstream.integration

import harness.RemoteNatsHarness
import harness.runBlocking
import io.natskt.NatsClient
import io.natskt.api.ConnectionPhase
import io.natskt.jetstream.JetStreamClient
import io.natskt.jetstream.internal.PersistentRequestSubscription
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertNotNull
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * A JetStream client answers its requests through one long lived reply inbox. The server forgets
 * that inbox when the connection ends, so after a reconnect the client must subscribe it again.
 */
class ReconnectInboxTest {
	@Test
	fun `a shared reply inbox serves requests after the client reconnects`() =
		RemoteNatsHarness.runBlocking { first ->
			RemoteNatsHarness.withServer { second ->
				val clientScope = CoroutineScope(SupervisorJob() + Dispatchers.Default + CoroutineExceptionHandler { _, _ -> })
				val client =
					NatsClient {
						servers = listOf(first.uri, second.uri)
						reconnectDebounce = 500.milliseconds
						connectTimeout = 5.seconds
						scope = clientScope
					}
				try {
					client.connect().getOrThrow()
					val js = JetStreamClient(client)
					// Pull consumers, key value buckets and object stores each hold one of these.
					val inbox = PersistentRequestSubscription(js, PersistentRequestSubscription.newSubscription(client))
					inbox.request(js.context.config.apiPrefix + "INFO", null, timeoutMs = 5_000)

					// Stop the server the client uses, which moves it to the other one.
					val port = client.serverInfo.value!!.port
					val current = listOf(first, second).first { it.uri.endsWith(":$port") }
					val survivor = listOf(first, second).first { it !== current }
					current.closeAsync()
					withTimeout(20.seconds) {
						client.connectionState.first {
							it.phase == ConnectionPhase.Connected && client.serverInfo.value
								?.port
								?.let { p -> survivor.uri.endsWith(":$p") } == true
						}
					}

					val reply = inbox.request(js.context.config.apiPrefix + "INFO", null, timeoutMs = 5_000)
					assertNotNull(reply.data, "the account info reply after the reconnect")
				} finally {
					clientScope.cancel()
				}
			}
		}
}
