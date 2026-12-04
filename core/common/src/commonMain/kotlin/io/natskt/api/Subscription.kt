package io.natskt.api

import io.natskt.api.internal.InternalNatsApi
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.StateFlow

public interface Subscription : AutoCloseable {
	public val subject: Subject
	public val queueGroup: String?
	public val sid: String
	public val isActive: StateFlow<Boolean>

	/**
	 * Collect messages from the subscription.
	 *
	 * Will auto-unsubscribe once nothing is collecting
	 */
	public val messages: Flow<Message>

	/**
	 * How many collectors receive this subscription's messages now. A message that arrives while
	 * none is attached is dropped, so a caller that shares [messages] waits for one before it
	 * causes a message to be sent here.
	 */
	@InternalNatsApi
	public val collectors: StateFlow<Int>

	/**
	 * Why the subscription stopped on its own, such as a collector falling behind its buffer or a
	 * failed start; `null` while it works. Set the moment it fails, before the collectors receive the
	 * messages held for them and then this error at the end of [messages].
	 */
	@InternalNatsApi
	public val failure: StateFlow<Throwable?>

	public suspend fun unsubscribe()

	/**
	 * Auto-unsubscribe after [after] more messages have been delivered.
	 *
	 * Sends `UNSUB <sid> <after>` to the server, which delivers up to [after] more
	 * messages on this subscription and then auto-unsubscribes server-side.
	 * Once [after] messages have been received, the subscription's [messages]
	 * flow completes and [isActive] flips to `false`.
	 *
	 * @throws IllegalArgumentException if [after] is not positive
	 */
	public suspend fun unsubscribe(after: Int)

	/**
	 * initiates [unsubscribe]
	 */
	abstract override fun close()
}
