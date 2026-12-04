package io.natskt.jetstream.integration

import harness.RemoteNatsHarness
import harness.runBlocking
import io.natskt.api.SlowConsumerException
import io.natskt.jetstream.api.JetStreamClient
import io.natskt.jetstream.api.consumer.JetStreamHeartbeatException
import io.natskt.jetstream.api.kv.KeyValueBucket
import io.natskt.jetstream.api.kv.KeyValueOperation
import io.natskt.jetstream.api.kv.KeyValueWatchConfig
import io.natskt.jetstream.api.kv.KeyValueWatchEvent
import io.natskt.jetstream.api.kv.KeyValueWatchOption
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.flow.transformWhile
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.time.Duration.Companion.seconds

/**
 * Covers [KeyValueBucket.watchEvents]: the caught up marker that ends the initial replay, and the
 * idle heartbeat check that ends a watch whose consumer the server no longer feeds.
 */
class KvWatchEventsTest {
	private var counter = 1

	private fun bucketName(base: String): String = "${base}_${counter++}"

	/** A readable form of one event, so a whole stream compares in one assertion. */
	private fun KeyValueWatchEvent.describe(): String =
		when (this) {
			KeyValueWatchEvent.CaughtUp -> "caught up"
			is KeyValueWatchEvent.Update ->
				when (entry.operation) {
					KeyValueOperation.Delete -> "delete ${entry.key}"
					KeyValueOperation.Purge -> "purge ${entry.key}"
					KeyValueOperation.Put, null -> "${entry.key}=${entry.value.decodeToString()}"
				}
		}

	/** Collects events up to and including the caught up marker. */
	private suspend fun Flow<KeyValueWatchEvent>.untilCaughtUp(): List<String> =
		withTimeout(5.seconds) {
			transformWhile {
				emit(it.describe())
				it != KeyValueWatchEvent.CaughtUp
			}.toList()
		}

	private suspend fun JetStreamClient.bucket(
		base: String,
		history: Int = 1,
	): KeyValueBucket {
		val bucketName = bucketName(base)
		return keyValueManager.create {
			name = bucketName
			this.history = history
		}
	}

	@Test
	fun `watch events catch up at once on an empty bucket`() =
		RemoteNatsHarness.runBlocking { server ->
			withJetStreamClient(server) { _, js ->
				val bucket = js.bucket("WE_EMPTY")

				assertEquals(listOf("caught up"), bucket.watchEvents(">").untilCaughtUp())
			}
		}

	@Test
	fun `watch events catch up at once when the filter matches no key`() =
		RemoteNatsHarness.runBlocking { server ->
			withJetStreamClient(server) { _, js ->
				val bucket = js.bucket("WE_NOMATCH")
				bucket.put("other", "v".encodeToByteArray())

				assertEquals(listOf("caught up"), bucket.watchEvents("missing").untilCaughtUp())
				assertEquals(listOf("caught up"), bucket.watchEvents(listOf("missing.*", "absent")).untilCaughtUp())
			}
		}

	@Test
	fun `watch events catch up after the latest value of every key and then report live updates`() =
		RemoteNatsHarness.runBlocking { server ->
			withJetStreamClient(server) { _, js ->
				val bucket = js.bucket("WE_LATEST")
				bucket.put("a", "1".encodeToByteArray())
				bucket.put("b", "1".encodeToByteArray())
				bucket.put("a", "2".encodeToByteArray())

				val events = Channel<String>(Channel.UNLIMITED)
				val job =
					launch {
						bucket.watchEvents(">").collect { events.send(it.describe()) }
					}

				withTimeout(5.seconds) {
					assertEquals(listOf("b=1", "a=2", "caught up"), List(3) { events.receive() })
					bucket.put("c", "1".encodeToByteArray())
					assertEquals("c=1", events.receive())
				}
				job.cancel()
			}
		}

	@Test
	fun `watch events with history catch up after every retained revision`() =
		RemoteNatsHarness.runBlocking { server ->
			withJetStreamClient(server) { _, js ->
				val bucket = js.bucket("WE_HISTORY", history = 5)
				bucket.put("a", "1".encodeToByteArray())
				bucket.put("a", "2".encodeToByteArray())
				bucket.put("b", "1".encodeToByteArray())
				bucket.put("a", "3".encodeToByteArray())

				val config = KeyValueWatchConfig(options = setOf(KeyValueWatchOption.IncludeHistory))
				assertEquals(
					listOf("a=1", "a=2", "b=1", "a=3", "caught up"),
					bucket.watchEvents(">", config).untilCaughtUp(),
				)
				assertEquals(
					listOf("a=1", "a=2", "a=3", "caught up"),
					bucket.watchEvents("a", config).untilCaughtUp(),
				)
			}
		}

	@Test
	fun `watch events catch up after delete and purge markers`() =
		RemoteNatsHarness.runBlocking { server ->
			withJetStreamClient(server) { _, js ->
				val bucket = js.bucket("WE_MARKERS", history = 5)
				bucket.put("a", "1".encodeToByteArray())
				bucket.put("b", "1".encodeToByteArray())
				bucket.put("c", "1".encodeToByteArray())
				bucket.delete("b")
				bucket.purge("c")

				assertEquals(
					listOf("a=1", "delete b", "purge c", "caught up"),
					bucket.watchEvents(">").untilCaughtUp(),
				)
				assertEquals(
					listOf("a=1", "b=1", "delete b", "purge c", "caught up"),
					bucket
						.watchEvents(">", KeyValueWatchConfig(options = setOf(KeyValueWatchOption.IncludeHistory)))
						.untilCaughtUp(),
				)
			}
		}

	@Test
	fun `watch events ignoring deletes still catch up when the replay ends on a marker`() =
		RemoteNatsHarness.runBlocking { server ->
			withJetStreamClient(server) { _, js ->
				val bucket = js.bucket("WE_IGNORE")
				bucket.put("a", "1".encodeToByteArray())
				bucket.put("b", "1".encodeToByteArray())
				bucket.delete("b")

				assertEquals(
					listOf("a=1", "caught up"),
					bucket
						.watchEvents(">", KeyValueWatchConfig(options = setOf(KeyValueWatchOption.IgnoreDelete)))
						.untilCaughtUp(),
				)
			}
		}

	@Test
	fun `watch events with updates only catch up before the first live update`() =
		RemoteNatsHarness.runBlocking { server ->
			withJetStreamClient(server) { _, js ->
				val bucket = js.bucket("WE_UPDATES")
				bucket.put("a", "old".encodeToByteArray())

				val events = Channel<String>(Channel.UNLIMITED)
				val job =
					launch {
						bucket
							.watchEvents(">", KeyValueWatchConfig(options = setOf(KeyValueWatchOption.UpdatesOnly)))
							.collect { events.send(it.describe()) }
					}

				withTimeout(5.seconds) {
					assertEquals("caught up", events.receive())
					bucket.put("a", "new".encodeToByteArray())
					assertEquals("a=new", events.receive())
				}
				job.cancel()
			}
		}

	@Test
	fun `a watch whose consumer the server dropped ends with a heartbeat error`() =
		RemoteNatsHarness.runBlocking { server ->
			withJetStreamClient(server) { _, js ->
				val bucket = js.bucket("WE_DROPPED")
				bucket.put("a", "1".encodeToByteArray())

				val caughtUp = CompletableDeferred<Unit>()
				val ended = CompletableDeferred<Throwable?>()
				val job =
					launch {
						try {
							bucket.watchEvents(">").collect {
								if (it == KeyValueWatchEvent.CaughtUp) caughtUp.complete(Unit)
							}
							ended.complete(null)
						} catch (e: Throwable) {
							ended.complete(e)
						}
					}

				withTimeout(5.seconds) { caughtUp.await() }
				val streamName = "KV_${bucket.name}"
				for (consumer in js.manager.getConsumerNames(streamName)) {
					js.manager.deleteConsumer(streamName, consumer)
				}

				// The watch uses a 5 second idle heartbeat and gives up after three missed beats.
				val error = withTimeout(30.seconds) { ended.await() }
				assertFailsWith<JetStreamHeartbeatException> { error?.let { throw it } ?: error("the watch completed") }
				job.cancel()
			}
		}

	@Test
	fun `an idle watch stays open while heartbeats arrive`() =
		RemoteNatsHarness.runBlocking { server ->
			withJetStreamClient(server) { _, js ->
				val bucket = js.bucket("WE_IDLE")

				val events = Channel<String>(Channel.UNLIMITED)
				val failure = CompletableDeferred<Throwable?>()
				val job =
					launch {
						try {
							bucket.watchEvents(">").collect { events.send(it.describe()) }
						} catch (e: Throwable) {
							failure.complete(e)
						}
					}

				assertEquals("caught up", withTimeout(5.seconds) { events.receive() })
				// Longer than three heartbeat intervals with no data.
				delay(20.seconds)
				assertNull(if (failure.isCompleted) failure.await() else null)
				bucket.put("a", "1".encodeToByteArray())
				assertEquals("a=1", withTimeout(5.seconds) { events.receive() })
				job.cancel()
			}
		}

	@Test
	fun `a watch stays open while its collector is slower than the heartbeat check`() =
		RemoteNatsHarness.runBlocking { server ->
			withJetStreamClient(server) { _, js ->
				val bucket = js.bucket("WE_SLOW")
				// More entries than the consumer buffers, so delivery waits on the collector.
				repeat(200) { bucket.put("k$it", "v".encodeToByteArray()) }

				val events =
					withTimeout(60.seconds) {
						bucket
							.watchEvents(">")
							.transformWhile {
								// Longer than three heartbeat intervals on the first entry.
								if (it is KeyValueWatchEvent.Update && it.entry.key == "k0") delay(20.seconds)
								emit(it)
								it != KeyValueWatchEvent.CaughtUp
							}.toList()
					}
				assertEquals(201, events.size)
			}
		}

	@Test
	fun `a watch that falls behind its buffer ends with an error instead of skipping entries`() =
		RemoteNatsHarness.runBlocking { server ->
			withJetStreamClient(server) { _, js ->
				val bucket = js.bucket("WE_OVERFLOW")
				val total = 5000
				repeat(total) { bucket.put("k$it", "v".encodeToByteArray()) }

				val keys = mutableListOf<String>()
				val error =
					runCatching {
						withTimeout(60.seconds) {
							bucket.watchEvents(">").collect {
								when (it) {
									KeyValueWatchEvent.CaughtUp -> throw CaughtUpBeforeError(keys.size)
									is KeyValueWatchEvent.Update -> {
										// Stall on the first entry while the server keeps sending.
										if (keys.isEmpty()) delay(5.seconds)
										keys += it.entry.key
									}
								}
							}
						}
					}.exceptionOrNull()
				assertIs<SlowConsumerException>(error, "the watch ended with $error")
				// Everything delivered before the error is the unbroken start of the replay.
				assertEquals(List(keys.size) { "k$it" }, keys)
			}
		}

	private class CaughtUpBeforeError(
		received: Int,
	) : RuntimeException("caught up after $received entries")
}
