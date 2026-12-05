package io.natskt.api

public open class NatsClientException(
	message: String? = null,
	cause: Throwable? = null,
) : RuntimeException(message, cause)

public class ConnectionClosedException(
	message: String? = null,
	cause: Throwable? = null,
) : NatsClientException(message, cause)

public class ConfigurationException(
	message: String? = null,
	cause: Throwable? = null,
) : NatsClientException(message, cause)

public class ProtocolException(
	message: String? = null,
	cause: Throwable? = null,
) : NatsClientException(message, cause)

public class StaleConnectionException(
	public val outstandingPings: Int,
) : NatsClientException("server stopped responding to pings ($outstandingPings outstanding)")

/**
 * Ends a subscription's messages when its collector fell so far behind that the subscription's
 * buffer of [capacity] messages filled up. Messages the server sent after that point are lost, so
 * the subscription stops instead of skipping them; subscribe again to continue.
 */
public class SlowConsumerException(
	public val subject: String,
	public val capacity: Int,
) : NatsClientException("subscription on $subject fell more than $capacity messages behind and stopped")
