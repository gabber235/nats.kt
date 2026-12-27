import com.diffplug.gradle.spotless.SpotlessExtension
import org.jetbrains.kotlin.gradle.dsl.KotlinMultiplatformExtension

plugins {
	alias(libs.plugins.kotlin.multiplatform) apply false
	alias(libs.plugins.kotlin.serialization) apply false
	alias(libs.plugins.spotless) apply false
}

subprojects {
	group = "io.github.n-hass"

	pluginManager.apply("com.diffplug.spotless")
	configure<SpotlessExtension> {
		kotlin {
			target("src/**/*.kt")
			ktlint(libs.versions.ktlint.get()).setEditorConfigPath(rootDir.resolve(".editorconfig"))
			trimTrailingWhitespace()
		}
	}

	// The sources keep upstream's multiplatform layout so its changes merge cleanly, with the JVM as
	// the only target: every target declared here would be configured inside the consumer's build.
	pluginManager.withPlugin("org.jetbrains.kotlin.multiplatform") {
		configure<KotlinMultiplatformExtension> {
			jvmToolchain(libs.versions.jdk.get().toInt())
			jvm()

			compilerOptions {
				// Upstream drops the results of runCatching and getOrThrow on purpose, all over its cleanup code.
				freeCompilerArgs.add("-Xreturn-value-checker=disable")
			}
		}
	}
}
