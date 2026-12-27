rootProject.name = "natskt"
enableFeaturePreview("TYPESAFE_PROJECT_ACCESSORS")

pluginManagement {
	repositories {
		mavenCentral()
		gradlePluginPortal()
	}
}

plugins {
	id("org.gradle.toolchains.foojay-resolver-convention") version "1.0.0"
}

dependencyResolutionManagement {
	repositories {
		mavenCentral()
	}
}

include("test-harness")

/*
 * Library projects are named after the artifactId upstream publishes them under. Gradle source
 * dependencies substitute an external module by the project's group and name, so
 * `io.github.n-hass:natskt-core` resolves to the project named natskt-core.
 */
fun includeLibrary(
	artifactId: String,
	directory: String,
) {
	include(artifactId)
	project(":$artifactId").projectDir = file(directory)
}

includeLibrary("natskt-core", "core")
includeLibrary("natskt-core-common", "core/common")
includeLibrary("natskt-transport-tcp", "core/transport-tcp")
includeLibrary("natskt-transport-ws", "core/transport-ws")
includeLibrary("natskt-internal", "internal")
includeLibrary("natskt-jetstream", "jetstream")
includeLibrary("natskt-nkeys", "nkeys")
includeLibrary("natskt-nuid", "nuid")
