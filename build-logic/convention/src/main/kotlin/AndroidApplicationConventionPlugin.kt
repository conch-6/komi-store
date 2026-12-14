import com.android.build.api.dsl.ApplicationExtension
import org.gradle.api.Plugin
import org.gradle.api.Project
import org.gradle.kotlin.dsl.configure
import zed.rainxch.githubstore.convention.configureKotlinAndroid
import zed.rainxch.githubstore.convention.libs

class AndroidApplicationConventionPlugin : Plugin<Project> {
    override fun apply(target: Project) {
        with(target) {
            with(pluginManager) {
                apply("com.android.application")
                apply("zed.rainxch.convention.quality")
            }

            extensions.configure<ApplicationExtension> {
                namespace = "zed.rainxch.githubstore"
                compileSdk =
                    libs
                        .findVersion("projectCompileSdkVersion")
                        .get()
                        .toString()
                        .toInt()

                defaultConfig {
                    applicationId = libs.findVersion("projectApplicationId").get().toString()
                    minSdk =
                        libs
                            .findVersion("projectMinSdkVersion")
                            .get()
                            .toString()
                            .toInt()
                    targetSdk =
                        libs
                            .findVersion("projectTargetSdkVersion")
                            .get()
                            .toString()
                            .toInt()
                    versionCode =
                        libs
                            .findVersion("projectVersionCode")
                            .get()
                            .toString()
                            .toInt()
                    versionName = libs.findVersion("projectVersionName").get().toString()
                    testInstrumentationRunner = "androidx.test.runner.AndroidJUnitRunner"
                }
                // Release ships arm64-v8a only.
                ndk {
                    abiFilters.add("arm64-v8a")
                }
                packaging {
                    resources {
                        excludes += "/META-INF/{AL2.0,LGPL2.1}"
                    }
                }
                // The CI workflow hands the keystore in through the environment; local builds stay unsigned.
                val keystorePath = System.getenv("KOMI_KEYSTORE_PATH")
                if (keystorePath != null) {
                    signingConfigs {
                        create("release") {
                            storeFile = rootProject.file(keystorePath)
                            storePassword = System.getenv("KOMI_KEYSTORE_PASSWORD")
                            keyAlias = System.getenv("KOMI_KEY_ALIAS")
                            keyPassword = System.getenv("KOMI_KEY_PASSWORD")
                        }
                    }
                }
                buildTypes {
                    getByName("release") {
                        signingConfig = signingConfigs.findByName("release")
                        isMinifyEnabled = true
                        isShrinkResources = true

                        proguardFiles(
                            getDefaultProguardFile("proguard-android-optimize.txt"),
                            "proguard-rules.pro",
                        )
                    }
                }

                configureKotlinAndroid(this)
            }
        }
    }
}
