package zed.rainxch.core.domain.repository

import kotlinx.coroutines.flow.Flow
import zed.rainxch.core.domain.model.installation.DownloadProgress

// One app handed to the delta workflow: the release asset the device runs, the asset it should
// move to, and the SHA-256 of the installed APK (hex, no prefix).
//
// Apps this store never installed have no recorded [oldUrl]. For them the workflow locates the
// old asset itself: [oldTag] is the release the device runs, [oldRepo] is "owner/repo" and
// [oldAssetName] is the new asset's file name, which usually only differs in its version.
// Either way the found APK must hash to [oldSha256] or no patch is produced.
data class DeltaAppRequest(
    val packageName: String,
    val oldUrl: String,
    val newUrl: String,
    val oldSha256: String,
    val oldTag: String = "",
    val oldRepo: String = "",
    val oldAssetName: String = "",
)

enum class DeltaStatus {
    IDLE,
    RUNNING,
    READY,
    FAILED,
}

data class DeltaState(
    val status: DeltaStatus = DeltaStatus.IDLE,
    val hasToken: Boolean = false,
    val isSubmitting: Boolean = false,
    val isBusy: Boolean = false,
    // Apps the last completed run produced a patch for.
    val readyCount: Int = 0,
)

/**
 * Incremental updates: a GitHub Actions workflow diffs the installed build against the new release
 * asset; the device then downloads the patch instead of the whole APK.
 */
interface DeltaRepository {
    fun observeState(): Flow<DeltaState>

    // Re-reads the latest workflow run; the app calls it on start and on resume.
    suspend fun refreshStatus()

    // Hands every updatable app to one workflow run. Returns null when accepted, else a reason.
    suspend fun start(requests: List<DeltaAppRequest>): String?

    // SHA-256 (hex) of the APK the device runs, or null when it cannot be read.
    suspend fun installedApkSha256(packageName: String): String?

    /**
     * When a ready patch targets [newUrl], returns a flow that downloads it, merges it with the
     * installed APK, writes the result to [suggestedFileName] in the downloads directory and
     * reports progress. Null when there is no patch for this target: the caller downloads the
     * whole asset as usual.
     */
    suspend fun patchedDownload(
        newUrl: String,
        suggestedFileName: String?,
    ): Flow<DownloadProgress>?

    /**
     * Downloads a precomputed patch artifact (from the delta repo), verifies it against the
     * installed APK and merges it into [suggestedFileName]. Null when nothing can be applied.
     */
    suspend fun patchedDownloadFromArtifact(
        artifactId: Long,
        packageName: String,
        suggestedFileName: String,
        token: String,
    ): Flow<DownloadProgress>?
}
