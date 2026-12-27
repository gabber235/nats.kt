plugins {
	alias(libs.plugins.kotlin.multiplatform)
	alias(libs.plugins.kotlin.serialization)
}

kotlin {
	explicitApi()

	sourceSets {
		commonMain.dependencies {
			api(projects.natsktCoreCommon)
			api(projects.natsktTransportWs)
			api(projects.natsktNuid)
			implementation(projects.natsktInternal)
			implementation(projects.natsktNkeys)

			implementation(libs.cryptography.random)
			implementation(libs.kotlinx.coroutines.core)
			implementation(libs.kotlinx.serialization.core)
			implementation(libs.kotlinx.serialization.json)

			implementation(libs.ktor.io)
			implementation(libs.ktor.network)
			implementation(libs.ktor.http)
		}

		jvmMain.dependencies {
			api(projects.natsktTransportTcp)
		}

		commonTest.dependencies {
			implementation(kotlin("test"))
			implementation(projects.testHarness)
			implementation(libs.cryptography.core)
			implementation(libs.cryptography.provider.jdk.bc)
			implementation(libs.kotlinx.coroutines.test)
			implementation(libs.turbine)
		}

		jvmTest.dependencies {
			implementation(libs.ktor.client.engine.cio)
			implementation(libs.ktor.client.engine.java)
			implementation(libs.ktor.client.engine.okhttp)
		}
	}
}
