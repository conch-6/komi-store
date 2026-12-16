package zed.rainxch.core.domain.repository

import kotlinx.coroutines.flow.Flow

// A repo that ships APKs only as GitHub Actions artifacts — no Releases, so the newest successful
// run's artifact is the latest build and the previous successful one is what the device runs.
// Kept apart from the library: one card, one repo, no Release matching involved.
enum class RunsAppPhase {
    IDLE,
    CHECKING,
    DELTA_WAITING,
    DOWNLOADING,
    INSTALLING,
    FAILED,
}

data class RunsAppState(
    val repo: String = "",
    val latestRunId: Long? = null,
    val latestRunNumber: Int = 0,
    val latestTitle: String = "",
    val latestDate: String = "",
    val artifactName: String = "",
    val artifactSizeBytes: Long = 0L,
    val installedVersion: String = "",
    val installedRunNumber: Int = 0,
    val hasToken: Boolean = false,
    val busy: Boolean = false,
    val phase: RunsAppPhase = RunsAppPhase.IDLE,
    val progressPercent: Int? = null,
    val message: String = "",
)

interface RunsAppRepository {
    fun observeState(): Flow<RunsAppState>

    // Reads the newest successful runs and the installed state; cheap enough for every resume.
    suspend fun refresh()

    // Installs the newest successful run's artifact: via a delta patch when the installed build
    // matches a still-listed run, otherwise the whole artifact zip.
    suspend fun update()

    // Artifact downloads need a token even on public repos; blank resets to the built-in one.
    suspend fun setToken(token: String)
}
