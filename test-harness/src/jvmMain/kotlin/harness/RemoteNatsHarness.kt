package harness

import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.test.TestResult
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds

/** Runs tests against a real `nats-server` from the `PATH`. Upstream starts it in another process, hence the name. */
public object RemoteNatsHarness {
	public suspend fun <T> withServer(
		enableTls: Boolean = false,
		tlsHandshakeFirst: Boolean = false,
		tlsRequireClientCert: Boolean = false,
		block: suspend (RemoteNatsServer) -> T,
	): T {
		val server =
			runInterruptible(Dispatchers.IO) {
				RemoteNatsServer(enableTls, tlsHandshakeFirst, tlsRequireClientCert)
			}
		return server.use { block(it) }
	}
}

private val exceptionHandler =
	CoroutineExceptionHandler { _, error ->
		// Failed TLS handshakes (e.g. mTLS rejection by the server) leave Ktor's TLS output
		// coroutine writing to a half-closed socket; the resulting "Broken pipe" surfaces
		// as a stray ClosedWriteChannelException after the test has already observed the
		// connect failure. Treat these IO-tail exceptions as non-fatal so test scenarios
		// that intentionally trigger handshake failures don't fail spuriously.
		val isTeardownIoTail =
			error::class.simpleName == "ClosedWriteChannelException" ||
				error.message.orEmpty().contains("Broken pipe")
		if (isTeardownIoTail) return@CoroutineExceptionHandler
		throw RuntimeException("unhandled exception", error)
	}

public fun RemoteNatsHarness.runBlocking(
	enableTls: Boolean = false,
	tlsHandshakeFirst: Boolean = false,
	tlsRequireClientCert: Boolean = false,
	block: suspend CoroutineScope.(RemoteNatsServer) -> Unit,
): TestResult =
	runTest(timeout = 2.minutes) {
		withContext(Dispatchers.Default.limitedParallelism(1) + exceptionHandler) {
			withServer(enableTls, tlsHandshakeFirst, tlsRequireClientCert) { server ->
				block(this, server)
			}
		}
	}

/** Returns once the server logged a line that matches [predicate], also when it did so before the call. */
public suspend fun waitForLog(
	server: RemoteNatsServer,
	predicate: (String) -> Boolean,
) {
	withTimeout(15.seconds) {
		while (server.logSnapshot().none(predicate)) {
			delay(50.milliseconds)
		}
	}
}
