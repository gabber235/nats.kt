plugins {
	alias(libs.plugins.kotlin.multiplatform)
}

kotlin {
	explicitApi()

	sourceSets {
		commonMain.dependencies {
			implementation(libs.cryptography.random)
		}

		jvmTest.dependencies {
			implementation(kotlin("test"))
		}
	}
}
