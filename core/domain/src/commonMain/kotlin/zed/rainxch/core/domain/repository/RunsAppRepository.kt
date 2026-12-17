package zed.rainxch.core.domain.repository

import kotlinx.coroutines.flow.Flow

// Apps that ship APKs only as GitHub Actions artifacts — no Releases. Their builds precompute a
// delta patch in conch-6/delta; one card per app, no Release matching involved.
enum class RunsAppPhase {
    IDLE,
    CHECKING,
    DOWNLOADING,
    INSTALLING,
    FAILED,
}

data class RunsAppState(
    val app: String = "",
    val latestRunId: Long? = null,
    val latestRunNumber: Int = 0,
    val latestTitle: String = "",
    val latestDate: String = "",
    val artifactName: String = "",
    val artifactSizeBytes: Long = 0L,
    val installedVersion: String = "",
    val installedRunNumber: Int = 0,
    val busy: Boolean = false,
    val phase: RunsAppPhase = RunsAppPhase.IDLE,
    val progressPercent: Int? = null,
    val message: String = "",
)

interface RunsAppRepository {
    fun observeState(): Flow<List<RunsAppState>>

    // Reads the newest successful delta runs in conch-6/delta and the installed state of every
    // tracked app; cheap enough for every resume.
    suspend fun refresh()

    // Installs [app]'s newest precomputed delta patch, verified against the installed APK.
    suspend fun update(app: String)
}
