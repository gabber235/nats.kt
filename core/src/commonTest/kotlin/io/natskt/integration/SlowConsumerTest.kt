package io.natskt.integration

import harness.RemoteNatsHarness
import harness.RemoteNatsServer
import harness.runBlocking
import io.natskt.NatsClient
import io.natskt.api.SlowConsumerException
import io.natskt.api.Subscription
import io.natskt.api.internal.InternalNatsApi
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.buffer
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds
import io.natskt.api.NatsClient as ApiNatsClient

class SlowConsumerTest {
	@Test
	fun `a subscription whose collector falls behind its buffer delivers what it held and then ends with an error`() =
		RemoteNatsHarness.runBlocking { server ->
			withSubscription(server, "slow.consumer") { client, subscription ->
				val release = CompletableDeferred<Unit>()
				val slow = collect(subscription, release)

				publishFarMoreThanBuffered(client, "slow.consumer")
				release.complete(Unit)

				val error = assertHeldThenFailed("the collector", slow)
				// The collector holds one message and the subscription hands it the next one, so the
				// buffer filled at message 2 + capacity; everything before it arrives.
				assertTrue(
					slow.received.size >= DELIVERED_BEFORE_OVERFLOW + error.capacity,
					"received ${slow.received.size}, the buffer held ${error.capacity}",
				)
			}
		}

	@Test
	fun `every collector of a subscription that falls behind receives every held message and then the error`() =
		RemoteNatsHarness.runBlocking { server ->
			withSubscription(server, "slow.consumers") { client, subscription ->
				val release = CompletableDeferred<Unit>()
				val fast = collect(subscription, release = null)
				val slow = collect(subscription, release)

				publishFarMoreThanBuffered(client, "slow.consumers")
				release.complete(Unit)

				val slowError = assertHeldThenFailed("the slow collector", slow)
				val fastError = assertHeldThenFailed("the fast collector", fast)
				assertTrue(slow.received.size >= DELIVERED_BEFORE_OVERFLOW + slowError.capacity, "the slow collector received ${slow.received.size}")
				assertEquals(slow.received, fast.received, "both collectors received the same messages")
				assertEquals(slowError, fastError, "both collectors received the same error")
			}
		}
}

/** How many messages had left the subscription for a collector that stalls on its first one. */
private const val DELIVERED_BEFORE_OVERFLOW = 2

/** Far more than the subscription buffers while a collector does not read. */
private const val TOTAL = 5000

private class Collector(
	val received: MutableList<Int>,
	val ended: CompletableDeferred<Throwable?>,
	val job: Job,
)

@OptIn(InternalNatsApi::class)
private suspend fun withSubscription(
	server: RemoteNatsServer,
	subject: String,
	block: suspend (ApiNatsClient, Subscription) -> Unit,
) {
	val client = NatsClient { this.server = server.uri }
	client.connect().getOrThrow()
	try {
		val subscription =
			client.subscribe(
				subject = subject,
				queueGroup = null,
				eager = true,
				replayBuffer = 0,
				unsubscribeOnLastCollector = false,
			)
		subscription.isActive.first { it }
		block(client, subscription)
	} finally {
		client.disconnect()
	}
}

/**
 * Collects [subscription] without a buffer of its own, so only the subscription holds messages. A
 * collector with [release] stalls on its first message until it completes.
 */
@OptIn(InternalNatsApi::class)
private suspend fun CoroutineScope.collect(
	subscription: Subscription,
	release: CompletableDeferred<Unit>?,
): Collector {
	val received = mutableListOf<Int>()
	val ended = CompletableDeferred<Throwable?>()
	val attached = subscription.collectors.value + 1
	val job =
		launch {
			try {
				subscription.messages.buffer(Channel.RENDEZVOUS).collect {
					release?.await()
					received += it.data!!.decodeToString().toInt()
				}
				ended.complete(null)
			} catch (e: Throwable) {
				ended.complete(e)
			}
		}
	subscription.collectors.first { it >= attached }
	return Collector(received, ended, job)
}

private suspend fun publishFarMoreThanBuffered(
	client: ApiNatsClient,
	subject: String,
) {
	repeat(TOTAL) { client.publish(subject, it.toString().encodeToByteArray()) }
	client.flush()
	delay(2.seconds)
}

/** The collector ended with a slow consumer error after an unbroken start of what was sent. */
private suspend fun assertHeldThenFailed(
	name: String,
	collector: Collector,
): SlowConsumerException {
	val error = withTimeoutOrNull(10.seconds) { collector.ended.await() }
	assertIs<SlowConsumerException>(error, "$name received ${collector.received.size} of $TOTAL messages without an error")
	assertEquals(List(collector.received.size) { it }, collector.received, "$name received a gap")
	collector.job.cancel()
	return error
}
