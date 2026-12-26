plugins {
	alias(libs.plugins.kotlin.multiplatform)
}

kotlin {
	explicitApi()

	sourceSets {
		jvmMain.dependencies {
			implementation(libs.kotlinx.coroutines.core)
			api(libs.kotlinx.coroutines.test)
		}
	}
}
