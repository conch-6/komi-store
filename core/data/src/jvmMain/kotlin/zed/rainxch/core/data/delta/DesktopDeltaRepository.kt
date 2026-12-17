package zed.rainxch.core.data.delta

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import zed.rainxch.core.domain.model.installation.DownloadProgress
import zed.rainxch.core.domain.repository.DeltaAppRequest
import zed.rainxch.core.domain.repository.DeltaRepository
import zed.rainxch.core.domain.repository.DeltaState

// The desktop build has no installed APK to diff against: incremental updates are off there.
class DesktopDeltaRepository : DeltaRepository {
    private val state = MutableStateFlow(DeltaState())

    override fun observeState(): Flow<DeltaState> = state

    override suspend fun refreshStatus() = Unit

    override suspend fun start(requests: List<DeltaAppRequest>): String = "unsupported on desktop"

    override suspend fun installedApkSha256(packageName: String): String? = null

    override suspend fun patchedDownload(
        newUrl: String,
        suggestedFileName: String?,
    ): Flow<DownloadProgress>? = null

    override suspend fun patchedDownloadFromArtifact(
        artifactId: Long,
        packageName: String,
        suggestedFileName: String,
        token: String,
    ): Flow<DownloadProgress>? = null
}
