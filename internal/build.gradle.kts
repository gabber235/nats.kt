plugins {
	alias(libs.plugins.kotlin.multiplatform)
	alias(libs.plugins.kotlin.serialization)
}

kotlin {
	sourceSets {
		commonMain.dependencies {
			api(projects.natsktCoreCommon)

			api(libs.kotlin.logging)
			implementation(libs.kotlinx.coroutines.core)
			implementation(libs.kotlinx.serialization.core)
			implementation(libs.kotlinx.serialization.json)

			implementation(libs.ktor.io)
			implementation(libs.ktor.network)
			implementation(libs.ktor.http)
		}
	}
}
