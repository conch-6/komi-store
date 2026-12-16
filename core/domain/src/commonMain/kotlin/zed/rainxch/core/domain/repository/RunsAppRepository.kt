package zed.rainxch.core.domain.repository

import kotlinx.coroutines.flow.Flow

// Repos that ship APKs only as GitHub Actions artifacts — no Releases, so the newest successful
// run's artifact is the latest build and the previous successful one is what the device runs.
// Kept apart from the library: one card per repo, no Release matching involved.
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
    fun observeState(): Flow<List<RunsAppState>>

    // Reads the newest successful runs and the installed state of every tracked repo; cheap enough
    // for every resume.
    suspend fun refresh()

    // Installs [repo]'s newest successful run artifact: via a delta patch when the installed build
    // matches a still-listed run, otherwise the whole artifact zip.
    suspend fun update(repo: String)

    // Artifact downloads need a token even on public repos; one token is shared by every repo.
    // Blank resets to the built-in one.
    suspend fun setToken(token: String)
}
