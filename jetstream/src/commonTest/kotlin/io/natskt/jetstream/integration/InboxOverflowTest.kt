package io.natskt.jetstream.integration

import harness.RemoteNatsHarness
import harness.runBlocking
import io.natskt.api.SlowConsumerException
import io.natskt.jetstream.api.AckPolicy
import io.natskt.jetstream.api.consumer.ConsumeOptions
import io.natskt.jetstream.api.consumer.PullConsumer
import kotlinx.coroutines.delay
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.time.Duration.Companion.seconds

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
}
