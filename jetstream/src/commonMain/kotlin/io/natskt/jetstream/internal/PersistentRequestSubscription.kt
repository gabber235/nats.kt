package io.natskt.jetstream.internal

import io.github.oshai.kotlinlogging.KotlinLogging
import io.ktor.utils.io.ClosedWriteChannelException
import io.natskt.api.ConnectionClosedException
import io.natskt.api.Message
import io.natskt.api.NatsClient
import io.natskt.api.Subscription
import io.natskt.api.internal.InternalNatsApi
import io.natskt.internal.NUID
import io.natskt.jetstream.api.JetStreamClient
import io.natskt.jetstream.api.JetStreamException
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.channels.ClosedSendChannelException
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.filterNotNull
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flatMapLatest
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.getAndUpdate
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.onSubscription
import kotlinx.coroutines.flow.shareIn
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.concurrent.Volatile
import kotlin.time.Duration.Companion.seconds

private val logger = KotlinLogging.logger { }

/**
 * A long lived reply inbox shared by every request, fetch and consume of one JetStream object. When
 * the inbox subscription fails, for example because a slow reader let it fall behind, the waiters of
 * that moment receive the error and later callers get a freshly subscribed inbox. A caller never
 * waits on an inbox that can no longer answer: it gets the error, a working inbox, or, when none
 * becomes available in time, an error saying so.
 */
@OptIn(InternalNatsApi::class)
internal open class PersistentRequestSubscription(
	internal val js: JetStreamClient,
	inboxSubscription: Subscription,
) : CanRequest,
	AutoCloseable {
	/**
	 * One inbox subscription and the share that hands its messages to every waiter. [onEnded] runs
	 * the moment the subscription fails, so a fresh inbox can serve new callers while the share still
	 * hands a slow waiter what it held; it may run again when the share ends.
	 */
	protected class Inbox(
		val subscription: Subscription,
		scope: CoroutineScope,
		onEnded: (Inbox) -> Unit,
	) {
		private val prefix = subscription.subject.raw.dropLast(1)

		/** An error that ended the share other than the subscription's own failure. */
		private val shareFailure = MutableStateFlow<Throwable?>(null)

		/**
		 * Why the inbox can no longer answer. The subscription reports its failure the moment it
		 * fails, while the share may still hold messages for a slow waiter long after.
		 */
		val failure: Throwable?
			get() = subscription.failure.value ?: shareFailure.value

		private val shared: SharedFlow<Message?> =
			subscription.messages
				.map<Message, Message?> { it }
				.catch { error ->
					shareFailure.value = error
					onEnded(this@Inbox)
					emit(null)
				}.shareIn(
					scope = scope,
					started = SharingStarted.Eagerly,
					replay = 0,
				)

		/**
		 * This inbox once the share receives the subscription's messages, and `null` before that or
		 * once the subscription failed, when a fresh inbox replaces it. The sharing coroutine starts
		 * dispatched, and the subscription drops a message no collector receives, so a reply that
		 * arrives before the share attaches is lost.
		 */
		val attachment: Flow<Inbox?> =
			combine(subscription.collectors, subscription.failure, shareFailure) { collectors, failure, shareFailure ->
				this.takeIf { collectors > 0 && failure == null && shareFailure == null }
			}

		private val failureWatch =
			scope.launch {
				subscription.failure.filterNotNull().first()
				onEnded(this@Inbox)
			}

		/** Stops watching for a failure once this inbox is no longer in use. */
		fun discard() {
			failureWatch.cancel()
		}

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

	/** What a caller attaches to: an inbox, a renewal in progress, or the end of this object. */
	private sealed interface Slot {
		class Open(
			val inbox: Inbox,
		) : Slot

		data object Renewing : Slot

		class Ended(
			val error: Throwable,
		) : Slot
	}

	@Volatile private var closed = false

	private val slot = MutableStateFlow<Slot>(Slot.Open(newInbox(inboxSubscription)))

	private fun newInbox(subscription: Subscription) = Inbox(subscription, js.client.scope, ::retire)

	/** Replaces [inbox] with a fresh one, unless it was already replaced or this object ended. */
	private fun retire(inbox: Inbox) {
		val previous = slot.getAndUpdate { if (it is Slot.Open && it.inbox === inbox) Slot.Renewing else it }
		if (previous is Slot.Open && previous.inbox === inbox) {
			inbox.discard()
			renew()
		}
	}

	private fun renew() {
		js.client.scope.launch {
			var settled = false
			try {
				while (!closed && !js.client.isClosed) {
					try {
						val inbox = newInbox(withTimeout(RENEW_ATTEMPT) { newSubscription(js.client) })
						settled = true
						// Store first: a close that ran meanwhile ended the slot, so the store fails here
						// and this renewal unsubscribes; a close that runs after finds the inbox.
						if (!slot.compareAndSet(Slot.Renewing, Slot.Open(inbox))) {
							inbox.discard()
							inbox.subscription.unsubscribeQuietly()
						} else if (inbox.failure != null) {
							// A failure before the store found no slot to retire; retiring again is harmless.
							retire(inbox)
						}
						return@launch
					} catch (e: TimeoutCancellationException) {
						logger.warn { "Renewing a JetStream reply inbox timed out, retrying" }
					} catch (e: CancellationException) {
						throw e
					} catch (e: Exception) {
						logger.warn(e) { "Failed to renew a JetStream reply inbox, retrying" }
					}
					delay(RENEW_RETRY)
				}
			} finally {
				// The renewal stopped without an inbox: this object or the client closed, or the scope ended.
				if (!settled) {
					slot.compareAndSet(Slot.Renewing, Slot.Ended(ConnectionClosedException("the client closed while renewing a JetStream reply inbox")))
				}
			}
		}
	}

	override val context: JetStreamContext
		get() = js.context

	/**
	 * Returns an inbox whose share receives the subscription's messages. Follows the inbox in use
	 * as it is replaced, so a caller never attaches to a failed one. Fails once this object ended, and
	 * after [NO_INBOX_WAIT] when no inbox becomes available.
	 */
	@OptIn(ExperimentalCoroutinesApi::class)
	protected suspend fun attachedInbox(): Inbox {
		val attached =
			withTimeoutOrNull(NO_INBOX_WAIT) {
				slot
					.flatMapLatest { current ->
						when (current) {
							is Slot.Open -> current.inbox.attachment.map { it?.let(Result.Companion::success) }
							Slot.Renewing -> flowOf(null)
							is Slot.Ended -> flowOf(Result.failure(current.error))
						}
					}.filterNotNull()
					.first()
			} ?: throw JetStreamException("no JetStream reply inbox became available within $NO_INBOX_WAIT")
		return attached.getOrThrow()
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

	override fun close() {
		closed = true
		val previous = slot.getAndUpdate { Slot.Ended(IllegalStateException("this JetStream object is closed")) }
		if (previous is Slot.Open) {
			previous.inbox.discard()
			js.client.scope.launch { previous.inbox.subscription.unsubscribeQuietly() }
		}
	}

	internal companion object {
		/**
		 * How long one renewal attempt may take before it is abandoned and retried. Not a hard bound:
		 * when the connection's writer is full on a stalled socket, the SUB waits for room while
		 * holding the subscription's lifecycle lock, and the abandoned attempt's cleanup waits for that
		 * lock until the stale connection check closes the writer.
		 */
		private val RENEW_ATTEMPT = 5.seconds
		private val RENEW_RETRY = 1.seconds

		/** How long a caller waits for an inbox while none is available. */
		private val NO_INBOX_WAIT = 15.seconds

		@OptIn(InternalNatsApi::class)
		suspend fun newSubscription(client: NatsClient): Subscription = client.subscribe(client.nextInbox() + ".*", replayBuffer = 0, unsubscribeOnLastCollector = false, eager = true)

		private suspend fun Subscription.unsubscribeQuietly() {
			try {
				unsubscribe()
			} catch (_: ClosedWriteChannelException) {
				// ignore if this runs on a closed connection
			} catch (_: ClosedSendChannelException) {
				// ignore if this runs on a closed connection
			}
		}
	}
}
