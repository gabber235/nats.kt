package io.natskt.jetstream.integration

import harness.RemoteNatsHarness
import harness.RemoteNatsServer
import harness.runBlocking
import io.natskt.NatsClient
import io.natskt.api.SlowConsumerException
import io.natskt.jetstream.JetStreamClient
import io.natskt.jetstream.api.AckPolicy
import io.natskt.jetstream.api.consumer.ConsumeOptions
import io.natskt.jetstream.api.consumer.PullConsumer
import io.natskt.jetstream.internal.PullConsumerImpl
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds
import io.natskt.jetstream.api.JetStreamClient as ApiJetStreamClient

/**
 * A pull consumer, key value bucket or object store shares one reply inbox for its whole life. When
 * a slow reader lets that inbox fall behind, the reader receives the error and the object keeps
 * working on a fresh inbox.
 */
class InboxOverflowTest {
	@Test
	fun `a consume that falls behind its inbox ends with an error and the consumer keeps working`() =
		RemoteNatsHarness.runBlocking { server ->
			withJetStreamClient(server) { _, js ->
				js.manager.createStream {
					name = "inbox_overflow"
					subject("inbox_overflow.>")
				}
				val total = 3000
				repeat(total) { js.publish("inbox_overflow.msg", "m$it".encodeToByteArray()) }

				val consumer: PullConsumer =
					js.stream("inbox_overflow").createPullConsumer {
						durableName = "inbox_overflow_consumer"
						ackPolicy = AckPolicy.None
					}

				var received = 0
				val error =
					runCatching {
						withTimeout(30.seconds) {
							consumer.consume(ConsumeOptions(batch = 2000, expires = 5.seconds)).collect {
								// Stall on the first message while the server delivers the whole batch.
								if (received == 0) delay(5.seconds)
								received++
							}
						}
					}.exceptionOrNull()
				assertIs<SlowConsumerException>(error, "consume ended with $error after $received messages")

				val fetched = withTimeout(15.seconds) { consumer.fetch(batch = 1, expires = 5.seconds) }
				assertEquals(1, fetched.size, "a fetch after the overflow receives a message")
			}
		}

	@Test
	fun `a consume and a request that start while an overflowing consume stalls end instead of hanging`() =
		RemoteNatsHarness.runBlocking { server ->
			withJetStreamClient(server) { _, js ->
				val consumer = overflowingConsumer(js, "inbox_window")
				val release = CompletableDeferred<Unit>()
				val stalled = launch { stallUntilOverflow(consumer, release) }
				// The inbox has failed and its share still holds messages for the stalled consume.
				delay(OVERFLOW_SETTLE)

				val consumed =
					async {
						runCatching {
							withTimeout(4.seconds) { consumer.consume(ConsumeOptions(batch = 2, expires = 2.seconds)).first() }
						}
					}
				val requested =
					async {
						runCatching { consumer.request(js.context.config.apiPrefix + "INFO", null, timeoutMs = 3_000) }
					}

				assertEndedWithoutHanging("the second consume", consumed.await())
				assertEndedWithoutHanging("the request", requested.await())
				release.complete(Unit)
				stalled.join()
			}
		}

	@Test
	fun `closing a consumer while its inbox renews leaves no inbox subscription behind`() =
		RemoteNatsHarness.runBlocking { server ->
			withJetStreamClient(server) { client, js ->
				js.manager.createStream {
					name = "inbox_close"
					subject("inbox_close.>")
				}
				val before = client.subscriptions.keys.toSet()
				val consumer = overflowingConsumer(js, "inbox_close", createStream = false)
				val release = CompletableDeferred<Unit>()
				val stalled = launch { stallUntilOverflow(consumer, release) }
				delay(OVERFLOW_SETTLE)
				release.complete(Unit)
				// The consume ends once the share reports the failure, which also starts the renewal.
				stalled.join()
				consumer.close()

				delay(2.seconds)
				assertEquals(emptySet(), client.subscriptions.keys - before, "subscriptions left after close")
			}
		}

	@Test
	fun `a consume after the client closed during an inbox renewal ends instead of hanging`() =
		RemoteNatsHarness.runBlocking { server ->
			// The client runs in a scope it does not own, so disconnecting it leaves the renewal running.
			val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default + CoroutineExceptionHandler { _, _ -> })
			val client = connectedClient(server, scope)
			try {
				val consumer = overflowingConsumer(JetStreamClient(client), "inbox_closed_client")
				val release = CompletableDeferred<Unit>()
				val stalled = launch { stallUntilOverflow(consumer, release) }
				delay(OVERFLOW_SETTLE)
				client.disconnect()
				release.complete(Unit)
				stalled.join()

				val consumed =
					runCatching {
						withTimeout(20.seconds) { consumer.consume(ConsumeOptions(batch = 2, expires = 2.seconds)).first() }
					}
				val error = consumed.exceptionOrNull()
				assertNotNull(error, "a consume on a closed client received a message")
				assertTrue(error !is TimeoutCancellationException, "the consume hung waiting for an inbox")
			} finally {
				scope.cancel()
			}
		}
}

/** How long the server takes to deliver a whole batch into a stalled inbox, which overflows it. */
private val OVERFLOW_SETTLE = 2.seconds

private suspend fun connectedClient(
	server: RemoteNatsServer,
	clientScope: CoroutineScope,
) = NatsClient {
	this.server = server.uri
	connectTimeout = 10.seconds
	maxReconnects = 3
	scope = clientScope
}.also { it.connect().getOrThrow() }

/** A pull consumer on a stream holding far more messages than its inbox buffers. */
private suspend fun overflowingConsumer(
	js: ApiJetStreamClient,
	stream: String,
	createStream: Boolean = true,
): PullConsumerImpl {
	if (createStream) {
		js.manager.createStream {
			name = stream
			subject("$stream.>")
		}
	}
	repeat(3000) { js.publish("$stream.msg", "m$it".encodeToByteArray()) }
	return js.stream(stream).createPullConsumer {
		durableName = "${stream}_consumer"
		ackPolicy = AckPolicy.None
	} as PullConsumerImpl
}

/** Consumes one large batch, holding the first message until [release] so the inbox overflows behind it. */
private suspend fun stallUntilOverflow(
	consumer: PullConsumer,
	release: CompletableDeferred<Unit>,
) {
	var first = true
	runCatching {
		withTimeout(30.seconds) {
			consumer.consume(ConsumeOptions(batch = 2000, expires = 5.seconds)).collect {
				if (first) {
					first = false
					release.await()
				}
			}
		}
	}
}

/** A caller on a failed inbox receives the inbox's error or a fresh inbox's answer, never a timeout. */
private fun assertEndedWithoutHanging(
	caller: String,
	outcome: Result<*>,
) {
	val error = outcome.exceptionOrNull() ?: return
	assertIs<SlowConsumerException>(error, "$caller ended with $error")
}
