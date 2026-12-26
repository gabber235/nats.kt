plugins {
	alias(libs.plugins.kotlin.multiplatform)
}

kotlin {
	explicitApi()

	sourceSets {
		commonMain.dependencies {
			implementation(libs.cryptography.core)
		}

		commonTest.dependencies {
			implementation(kotlin("test"))
			implementation(libs.cryptography.provider.jdk)
			implementation(libs.kotlinx.coroutines.test)
		}

		jvmTest.dependencies {
			implementation(libs.nkeys.java)
		}
	}
}
