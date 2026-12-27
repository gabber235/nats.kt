plugins {
	alias(libs.plugins.kotlin.multiplatform)
}

kotlin {
	explicitApi()

	sourceSets {
		commonMain.dependencies {
			implementation(projects.natsktCoreCommon)
			implementation(libs.cryptography.random)
			implementation(libs.kotlinx.coroutines.core)

			implementation(libs.ktor.io)
			implementation(libs.ktor.network)
			implementation(libs.ktor.client.core)
			implementation(libs.ktor.client.websockets)
		}
	}
}
