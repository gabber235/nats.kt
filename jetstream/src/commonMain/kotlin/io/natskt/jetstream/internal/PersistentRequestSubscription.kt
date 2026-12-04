package io.natskt.jetstream.internal

import io.github.oshai.kotlinlogging.KotlinLogging
import io.ktor.utils.io.ClosedWriteChannelException
import io.natskt.api.Message
import io.natskt.api.NatsClient
import io.natskt.api.Subscription
import io.natskt.api.internal.InternalNatsApi
import io.natskt.internal.NUID
import io.natskt.jetstream.api.JetStreamClient
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.channels.ClosedSendChannelException
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.filterNotNull
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.onSubscription
import kotlinx.coroutines.flow.shareIn
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import kotlin.concurrent.Volatile
import kotlin.time.Duration.Companion.seconds

private val logger = KotlinLogging.logger { }

/**
 * A long lived reply inbox shared by every request, fetch and consume of one JetStream object. When
 * the inbox subscription fails, for example because a slow reader let it fall behind, the waiters of
 * that moment receive the error and later callers get a freshly subscribed inbox.
 */
@OptIn(InternalNatsApi::class)
internal open class PersistentRequestSubscription(
	internal val js: JetStreamClient,
	inboxSubscription: Subscription,
) : CanRequest,
	AutoCloseable {
	/** One inbox subscription and the share that hands its messages to every waiter. */
	protected inner class Inbox(
		val subscription: Subscription,
	) {
		private val prefix = subscription.subject.raw.dropLast(1)

		/** Set before the share reports it, so a waiter that registers later still sees it. */
		@Volatile private var failure: Throwable? = null

		private val shared: SharedFlow<Message?> =
			subscription.messages
				.map<Message, Message?> { it }
				.catch { error ->
					failure = error
					current.compareAndSet(this@Inbox, null)
					renew()
					emit(null)
				}.shareIn(
					scope = js.client.scope,
					started = SharingStarted.Eagerly,
					replay = 0,
				)

		fun nextReplySubject(): String = prefix + NUID.nextSequence()

		/**
		 * The inbox's messages from the moment [onSubscribed] runs, which is after this collector
		 * registers, so a reply to what it publishes cannot slip past. Ends with the inbox's failure.
		 */
		fun messages(onSubscribed: suspend () -> Unit = {}): Flow<Message> =
			shared
				.onSubscription {
					failure?.let { throw it }
					onSubscribed()
				}.map { it ?: throw failure!! }
	}

	@Volatile private var closed = false

	/** The inbox in use; `null` while a failed one is being replaced. */
	private val current = MutableStateFlow<Inbox?>(Inbox(inboxSubscription))

	private fun renew() {
		js.client.scope.launch {
			while (!closed) {
				try {
					val inbox = Inbox(newSubscription(js.client))
					if (closed) inbox.subscription.unsubscribe() else current.value = inbox
					return@launch
				} catch (e: CancellationException) {
					throw e
				} catch (e: Exception) {
					logger.warn(e) { "Failed to renew a JetStream reply inbox, retrying" }
					delay(RENEW_RETRY)
				}
			}
		}
	}

	override val context: JetStreamContext
		get() = js.context

	/**
	 * Returns the inbox once its share receives the subscription's messages. The sharing coroutine
	 * starts dispatched, and the subscription drops a message no collector receives, so a reply that
	 * arrives before the share attaches is lost.
	 */
	protected suspend fun attachedInbox(): Inbox {
		val inbox = current.filterNotNull().first()
		inbox.subscription.collectors.first { it > 0 }
		return inbox
	}

	override suspend fun request(
		subject: String,
		message: String?,
		headers: Map<String, List<String>>?,
		timeoutMs: Long,
	): Message =
		withTimeout(timeoutMs) {
			val inbox = attachedInbox()
			val replyTo = inbox.nextReplySubject()
			inbox
				.messages {
					js.client.publish(subject, message?.encodeToByteArray(), headers, replyTo = replyTo)
				}.filter { incoming -> incoming.subject.raw == replyTo }
				.first()
		}

	@OptIn(InternalNatsApi::class)
	override fun close() {
		js.client.scope.launch {
			closed = true
			try {
				current.value?.subscription?.unsubscribe()
			} catch (_: ClosedWriteChannelException) {
				// ignore if this runs on a closed connection
			} catch (_: ClosedSendChannelException) {
				// ignore if this runs on a closed connection
			}
		}
	}

	internal companion object {
		private val RENEW_RETRY = 1.seconds

		@OptIn(InternalNatsApi::class)
		suspend fun newSubscription(client: NatsClient): Subscription = client.subscribe(client.nextInbox() + ".*", replayBuffer = 0, unsubscribeOnLastCollector = false, eager = true)
	}
}
