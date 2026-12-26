package harness

import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.TimeUnit
import kotlin.concurrent.thread
import kotlin.io.path.ExperimentalPathApi
import kotlin.io.path.deleteRecursively
import kotlin.io.path.exists
import kotlin.io.path.readText

/** A `nats-server` process of its own, listening on ports the server picks. */
public class RemoteNatsServer internal constructor(
	private val enableTls: Boolean,
	private val tlsHandshakeFirst: Boolean,
	private val tlsRequireClientCert: Boolean,
) : AutoCloseable {
	private val directory: Path = Files.createTempDirectory("natskt-server")
	private val outputLines = mutableListOf<String>()

	/** PEM encoded server CA certificate, not the leaf, so tests pin the root. Present when TLS is enabled. */
	public var tlsServerCertPem: String? = null
		private set

	/** PEM encoded client certificate the server accepts. Present when it requires one. */
	public var tlsClientCertPem: String? = null
		private set

	/** PKCS#8 PEM encoded private key of [tlsClientCertPem]. */
	public var tlsClientKeyPem: String? = null
		private set

	private val process: Process =
		ProcessBuilder("nats-server", "-DV", "-c", writeConfig().toString())
			.redirectErrorStream(true)
			.start()
	private val reader =
		thread(isDaemon = true, name = "nats-server-output") {
			try {
				process.inputStream.bufferedReader().forEachLine { line ->
					synchronized(outputLines) { outputLines += line }
				}
			} catch (_: IOException) {
				// Stopping the process closes its output.
			}
		}
	private val ports: String = awaitPorts()

	public val tcpUri: String = "nats://127.0.0.1:${port("nats")}"
	public val uri: String get() = tcpUri
	public val tlsUri: String? = if (enableTls) "tls://localhost:${port("nats")}" else null
	public val websocketUri: String = "ws://127.0.0.1:${port("websocket")}"

	public fun logSnapshot(): List<String> = synchronized(outputLines) { outputLines.toList() }

	@OptIn(ExperimentalPathApi::class)
	override fun close() {
		process.destroy()
		if (!process.waitFor(3, TimeUnit.SECONDS)) {
			process.destroyForcibly().waitFor()
		}
		reader.join()
		directory.deleteRecursively()
	}

	/** Waits for the file in which the server reports its ports, which it writes once it listens on all of them. */
	private fun awaitPorts(): String {
		val file = directory.resolve("nats-server_${process.pid()}.ports")
		val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
		while (System.nanoTime() < deadline && process.isAlive) {
			val content = if (file.exists()) file.readText() else ""
			if (content.trimEnd().endsWith("}")) return content
			Thread.sleep(10)
		}
		val output = logSnapshot().joinToString("\n")
		close()
		error("nats-server did not start:\n$output")
	}

	private fun port(protocol: String): Int =
		Regex(""""$protocol":\s*\[\s*"[^"]*:(\d+)"""")
			.find(ports)
			?.groupValues
			?.get(1)
			?.toInt()
			?: error("nats-server reported no $protocol port: $ports")

	private fun writeConfig(): Path {
		val tls =
			if (enableTls) {
				generateServerCert()
				buildString {
					appendLine("tls {")
					appendLine("cert_file: \"${directory.resolve("server-cert.pem")}\"")
					appendLine("key_file: \"${directory.resolve("server-key.pem")}\"")
					if (tlsRequireClientCert) {
						appendLine("ca_file: \"${generateClientCa()}\"")
						appendLine("verify: true")
					}
					if (tlsHandshakeFirst) appendLine("handshake_first: true")
					appendLine("}")
				}
			} else {
				""
			}

		val config =
			"""
			host: "127.0.0.1"
			port: -1
			ports_file_dir: "$directory"

			jetstream {
				store_dir: "$directory"
				strict: true
			}

			websocket {
				host: "127.0.0.1"
				port: -1
				no_tls: true
			}
			""".trimIndent()

		return Files.writeString(directory.resolve("nats-server.conf"), "$config\n$tls")
	}

	private fun generateServerCert() {
		val caKey = directory.resolve("server-ca-key.pem")
		val caCert = directory.resolve("server-ca-cert.pem")
		val keyFile = directory.resolve("server-key.pem")
		val csrFile = directory.resolve("server.csr")
		val certFile = directory.resolve("server-cert.pem")
		val extFile = directory.resolve("server-cert.ext")

		Files.writeString(
			extFile,
			"basicConstraints=critical,CA:FALSE\n" +
				"keyUsage=critical,digitalSignature,keyEncipherment,keyAgreement\n" +
				"subjectAltName=DNS:localhost,IP:127.0.0.1\n" +
				"extendedKeyUsage=serverAuth\n",
		)

		runOpenssl(
			"req",
			"-x509",
			"-newkey",
			"ec",
			"-pkeyopt",
			"ec_paramgen_curve:prime256v1",
			"-keyout",
			caKey.toString(),
			"-out",
			caCert.toString(),
			"-days",
			"1",
			"-nodes",
			"-subj",
			"/CN=natskt Test Server CA",
			"-addext",
			"basicConstraints=critical,CA:TRUE",
			"-addext",
			"keyUsage=critical,keyCertSign,cRLSign",
		)

		runOpenssl(
			"req",
			"-new",
			"-newkey",
			"ec",
			"-pkeyopt",
			"ec_paramgen_curve:prime256v1",
			"-keyout",
			keyFile.toString(),
			"-out",
			csrFile.toString(),
			"-nodes",
			"-subj",
			"/CN=localhost",
		)

		runOpenssl(
			"x509",
			"-req",
			"-in",
			csrFile.toString(),
			"-CA",
			caCert.toString(),
			"-CAkey",
			caKey.toString(),
			"-CAcreateserial",
			"-out",
			certFile.toString(),
			"-days",
			"1",
			"-extfile",
			extFile.toString(),
		)

		// Expose the CA so tests can trust the chain by trusting the root.
		tlsServerCertPem = Files.readString(caCert)
	}

	private fun generateClientCa(): Path {
		val caKey = directory.resolve("client-ca-key.pem")
		val caCert = directory.resolve("client-ca-cert.pem")
		val clientKey = directory.resolve("client-key.pem")
		val clientKeyPkcs8 = directory.resolve("client-key-pkcs8.pem")
		val clientCsr = directory.resolve("client.csr")
		val clientCert = directory.resolve("client-cert.pem")
		val extFile = directory.resolve("client-cert.ext")

		Files.writeString(extFile, "extendedKeyUsage=clientAuth\n")

		// Use RSA for the client cert: Ktor's CIO TLS implementation rejects ECDSA
		// client certs during the handshake (see TLSClientHandshake.sendClientCertificate).
		runOpenssl(
			"req",
			"-x509",
			"-newkey",
			"rsa:2048",
			"-keyout",
			caKey.toString(),
			"-out",
			caCert.toString(),
			"-days",
			"1",
			"-nodes",
			"-subj",
			"/CN=Test Client CA",
		)

		runOpenssl(
			"req",
			"-new",
			"-newkey",
			"rsa:2048",
			"-keyout",
			clientKey.toString(),
			"-out",
			clientCsr.toString(),
			"-nodes",
			"-subj",
			"/CN=test-client",
		)

		runOpenssl(
			"x509",
			"-req",
			"-in",
			clientCsr.toString(),
			"-CA",
			caCert.toString(),
			"-CAkey",
			caKey.toString(),
			"-CAcreateserial",
			"-out",
			clientCert.toString(),
			"-days",
			"1",
			"-extfile",
			extFile.toString(),
		)

		runOpenssl(
			"pkcs8",
			"-topk8",
			"-nocrypt",
			"-in",
			clientKey.toString(),
			"-out",
			clientKeyPkcs8.toString(),
		)

		tlsClientCertPem = Files.readString(clientCert)
		tlsClientKeyPem = Files.readString(clientKeyPkcs8)

		return caCert
	}

	private fun runOpenssl(vararg args: String) {
		val process =
			ProcessBuilder(listOf("openssl") + args)
				.redirectErrorStream(true)
				.start()
		val exitCode = process.waitFor()
		if (exitCode != 0) {
			val output = process.inputStream.bufferedReader().readText()
			throw IllegalStateException("openssl ${args.joinToString(" ")} failed (exit $exitCode): $output")
		}
	}
}
