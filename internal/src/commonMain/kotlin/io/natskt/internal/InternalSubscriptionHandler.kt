package io.natskt.internal

import io.natskt.api.Message
import io.natskt.api.Subscription

interface InternalSubscriptionHandler : Subscription {
	suspend fun emit(msg: Message)

	/**
	 * How many more messages the subscription delivers before the server ends it, once a caller
	 * limited it with `unsubscribe(after)`; `null` without a limit. A new connection sends this
	 * limit again after the subscription's SUB.
	 */
	val remainingDeliveries: Int?

	/**
	 * Stops the subscription because nothing more can reach it, such as when the client stops
	 * reconnecting: each collector receives [error] after every message held for it.
	 */
	fun fail(error: Throwable)
}
