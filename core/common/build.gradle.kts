plugins {
	alias(libs.plugins.kotlin.multiplatform)
}

kotlin {
	explicitApi()

	sourceSets {
		commonMain.dependencies {
			api(libs.kotlin.logging)
			implementation(libs.kotlinx.coroutines.core)

			implementation(libs.ktor.io)
			implementation(libs.ktor.network)
			implementation(libs.ktor.http)
		}
	}
}
