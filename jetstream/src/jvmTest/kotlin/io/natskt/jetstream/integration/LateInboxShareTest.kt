package io.natskt.jetstream.integration

import harness.RemoteNatsHarness
import harness.runBlocking
import io.natskt.api.Message
import io.natskt.api.NatsClient
import io.natskt.api.Subscription
import io.natskt.jetstream.api.AckPolicy
import io.natskt.jetstream.api.consumer.ConsumeOptions
import io.natskt.jetstream.internal.PersistentRequestSubscription
import io.natskt.jetstream.internal.PullConsumerImpl
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.emitAll
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * A persistent inbox shares its subscription's messages through a coroutine that a busy machine can start
 * late. What the server delivers to the inbox before that share attaches still reaches the caller that
 * caused it: a request receives its reply and a pull consumer receives the messages its first pull asked for.
 */
class LateInboxShareTest {
	@Test
	fun `a request receives its reply when the inbox share attaches late`() =
		RemoteNatsHarness.runBlocking { server ->
			withJetStreamClient(server) { client, js ->
				val inbox = PersistentRequestSubscription(js, heldBackInbox(client))

				val reply = inbox.request(js.context.config.apiPrefix + "INFO", null, timeoutMs = 3_000)

				assertNotNull(reply.data, "the account info reply")
			}
		}

	@Test
	fun `the first fetch of a pull consumer receives its messages when the inbox share attaches late`() =
		RemoteNatsHarness.runBlocking { server ->
			withJetStreamClient(server) { client, js ->
				js.manager.createStream {
					name = "late_fetch"
					subject("late_fetch.>")
				}
				js.publish("late_fetch.msg", "fetched".encodeToByteArray())
				js.stream("late_fetch").createPullConsumer {
					durableName = "late_fetch_consumer"
					ackPolicy = AckPolicy.None
				}
				val consumer = PullConsumerImpl("late_fetch_consumer", "late_fetch", js, heldBackInbox(client), null)

				val fetched = consumer.fetch(batch = 1, expires = 3.seconds)

				assertEquals(listOf("fetched"), fetched.map { it.data!!.decodeToString() })
			}
		}

	@Test
	fun `consume receives the messages of its first pull when the inbox share attaches late`() =
		RemoteNatsHarness.runBlocking { server ->
			withJetStreamClient(server) { client, js ->
				js.manager.createStream {
					name = "late_consume"
					subject("late_consume.>")
				}
				js.publish("late_consume.msg", "consumed".encodeToByteArray())
				js.stream("late_consume").createPullConsumer {
					durableName = "late_consume_consumer"
					ackPolicy = AckPolicy.None
				}
				val consumer = PullConsumerImpl("late_consume_consumer", "late_consume", js, heldBackInbox(client), null)

				val consumed =
					withTimeoutOrNull(5.seconds) {
						consumer.consume(ConsumeOptions(batch = 2, expires = 2.seconds)).first()
					}

				assertEquals("consumed", consumed?.data?.decodeToString())
			}
		}
}

/** How long the share stays held back when the server delivers nothing to the inbox. */
private val QUIET = 1.seconds

/**
 * How long the share stays held back after the server delivered to the inbox. The connection hands the inbox
 * its copy of a delivery right next to the observer's copy, so this leaves ample time for it to arrive first.
 */
private val GRACE = 200.milliseconds

/**
 * A persistent inbox subscription whose share attaches late: only once the server delivered something to the
 * inbox, or after [QUIET] when it delivers nothing. The share starts in its own coroutine, and on a busy machine
 * the thread for that coroutine can come later than a reply; holding back the share's collection reproduces that
 * without depending on how the share's coroutine is named or dispatched.
 */
private suspend fun CoroutineScope.heldBackInbox(client: NatsClient): Subscription {
	val inbox = PersistentRequestSubscription.newSubscription(client)
	// A second subscription on the inbox's subject sees each delivery; its replay buffer keeps what arrives
	// before its collector attaches.
	val observer = client.subscribe(inbox.subject, replayBuffer = 16, unsubscribeOnLastCollector = false)
	val attach = CompletableDeferred<Unit>()
	launch {
		withTimeoutOrNull(QUIET) { observer.messages.first() }
		delay(GRACE)
		attach.complete(Unit)
		observer.unsubscribe()
	}
	return HeldBackSubscription(inbox, attach)
}

private class HeldBackSubscription(
	private val inbox: Subscription,
	attach: Deferred<Unit>,
) : Subscription by inbox {
	override val messages: Flow<Message> =
		flow {
			attach.await()
			emitAll(inbox.messages)
		}
}
