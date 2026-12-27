# NATS.kt for Typewriter

A fork of [n-hass/nats.kt](https://github.com/n-hass/nats.kt), the Kotlin client for [NATS](https://nats.io),
based on its release **0.9.2**. It carries fixes that release does not have and builds only what
[Typewriter](https://github.com/gabber235/Typewriter) uses: the JVM target of the core client and JetStream.
For how to use the client, read [upstream's documentation](https://n-hass.github.io/nats.kt/).

The `typewriter` branch holds the fork.

## Why the fork exists

No upstream release has these changes yet. Drop each one when a release solves it, and the fork once none is left.

| Change | Without it |
|---|---|
| Subscriptions are sent again after a reconnect | A subscription looks active after a reconnect and receives nothing |
| A subscription that falls behind ends with `SlowConsumerException` | Messages are dropped without a sign |
| `KeyValueBucket.watchEvents` reports when a watch caught up | A caller cannot tell replayed entries from live ones |
| A push consumer whose heartbeats stop ends with `JetStreamHeartbeatException` ([upstream issue 19](https://github.com/n-hass/nats.kt/issues/19)) | A watch the server dropped stalls forever |
| A failed JetStream reply inbox is replaced, and a request waits until its inbox is attached | Replies are lost and requests time out |
| A publish is sent again only when no stream answered | A publish that timed out can be stored twice, and a refused one is tried three times |
| `NatsClient.roundTrip` waits for the PONG of its own PING | A caller cannot know that the server processed its subscriptions |
| `NUID` is safe to call from many threads | Two requests can share an inbox and receive each other's replies |
| kotlinx serialization stays on 1.11 | Typewriter holds that version, since 1.12 refuses JSON nested deeper than 400 levels |

## How Typewriter uses it

Gradle builds the fork from source at a Git tag, through `sourceControl` in Typewriter's
`services/settings.gradle.kts`. The `nats` version in `services/libs.versions.toml` names the tag. That brings
these limits:

- A library project has the name of the artifact it replaces, because Gradle matches on the project name.
- The fork cannot contain an included build.
- Its build runs inside Typewriter's, so it declares no target, plugin or publication that Typewriter does not need.

Nothing is published. To release a change, push a tag for the commit and name it in Typewriter.

## Development

`nix develop` provides the JDK, `nats-server` and `openssl`. The tests start their own servers.

```sh
./gradlew spotlessApply   # format
./gradlew spotlessCheck jvmTest
```

The library sources keep upstream's directories and formatting, so its changes merge without conflicts. To take a
new release, merge its tag into `typewriter`, keep the files this fork deleted out, and update
`CLIENT_VERSION` and the table above.

## License

[Apache 2.0](LICENSE), like upstream.
