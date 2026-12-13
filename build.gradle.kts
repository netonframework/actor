plugins {
    kotlin("multiplatform") version "2.5.0"
}

group = "com.netonstream"
version = "0.1.0-SNAPSHOT"

repositories { mavenCentral() }

kotlin {
    macosArm64()
    linuxX64()
    linuxArm64()
    sourceSets {
        commonMain.dependencies {
            api("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.11.0")
        }
        commonTest.dependencies { implementation(kotlin("test")) }
    }
}
