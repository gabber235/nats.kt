plugins {
	alias(libs.plugins.kotlin.multiplatform)
	alias(libs.plugins.kotlin.serialization)
}

kotlin {
	explicitApi()

	sourceSets {
		commonMain.dependencies {
			implementation(projects.natsktCore)
			implementation(projects.natsktCoreCommon)
			implementation(projects.natsktInternal)
			implementation(libs.cryptography.core)
			implementation(libs.kotlinx.coroutines.core)
			implementation(libs.kotlinx.serialization.core)
			implementation(libs.kotlinx.serialization.json)
			implementation(libs.ktor.http)
		}

		commonTest.dependencies {
			implementation(kotlin("test"))
			implementation(projects.testHarness)
			implementation(libs.cryptography.provider.jdk)
			implementation(libs.kotest.assertions.core)
			implementation(libs.kotlinx.coroutines.test)
			implementation(libs.turbine)
		}

		jvmTest.dependencies {
			runtimeOnly(libs.slf4j.simple)
		}
	}
}
