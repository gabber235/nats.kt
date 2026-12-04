package io.natskt.integration

import harness.RemoteNatsHarness
import harness.runBlocking
import io.natskt.NatsClient
import io.natskt.api.SlowConsumerException
import io.natskt.api.internal.InternalNatsApi
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds

class SlowConsumerTest {
	@OptIn(InternalNatsApi::class)
	@Test
	fun `a subscription whose collector falls behind its buffer delivers what it held and then ends with an error`() =
		RemoteNatsHarness.runBlocking { server ->
			val client = NatsClient { this.server = server.uri }
			client.connect().getOrThrow()
			try {
				val subscription =
					client.subscribe(
						subject = "slow.consumer",
						queueGroup = null,
						eager = true,
						replayBuffer = 0,
						unsubscribeOnLastCollector = false,
					)
				subscription.isActive.first { it }

				val received = mutableListOf<Int>()
				val reading = CompletableDeferred<Unit>()
				val ended = CompletableDeferred<Throwable?>()
				val job =
					launch {
						try {
							subscription.messages.collect {
								reading.await()
								received += it.data!!.decodeToString().toInt()
							}
							ended.complete(null)
						} catch (e: Throwable) {
							ended.complete(e)
						}
					}
				subscription.collectors.first { it > 0 }

				// Far more than the subscription buffers while the collector does not read.
				val total = 5000
				repeat(total) { client.publish("slow.consumer", it.toString().encodeToByteArray()) }
				client.flush()
				delay(2.seconds)
				reading.complete(Unit)

				val error = withTimeoutOrNull(10.seconds) { ended.await() }
				assertIs<SlowConsumerException>(error, "received ${received.size} of $total messages without an error")
				// Everything delivered before the error is the unbroken start of what was sent, and
				// includes every message the subscription held when it fell behind.
				assertEquals(List(received.size) { it }, received)
				assertTrue(received.size >= error.capacity, "received ${received.size}, the buffer held ${error.capacity}")
				job.cancel()
			} finally {
				client.disconnect()
			}
		}
}
