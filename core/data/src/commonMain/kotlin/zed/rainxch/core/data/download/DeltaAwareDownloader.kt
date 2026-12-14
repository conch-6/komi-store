package zed.rainxch.core.data.download

import co.touchlab.kermit.Logger
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.emitAll
import kotlinx.coroutines.flow.flow
import zed.rainxch.core.domain.model.installation.DownloadProgress
import zed.rainxch.core.domain.network.AssetIdentity
import zed.rainxch.core.domain.repository.DeltaRepository
import zed.rainxch.core.domain.system.MultiSourceDownloader

/**
 * Sits in front of [inner]: when a ready delta patch targets the requested asset, the merged APK
 * lands in the downloads directory under the same file name and the caller never downloads the
 * whole asset. Anything else, including a failed patch, falls through to [inner].
 */
class DeltaAwareDownloader(
    private val inner: MultiSourceDownloader,
    private val deltaRepository: DeltaRepository,
) : MultiSourceDownloader {
    override fun download(
        githubUrl: String,
        suggestedFileName: String?,
        identity: AssetIdentity?,
    ): Flow<DownloadProgress> =
        flow {
            val patched =
                try {
                    if (suggestedFileName.isNullOrBlank()) {
                        null
                    } else {
                        deltaRepository.patchedDownload(githubUrl, suggestedFileName)
                    }
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    Logger.w(e) { "Delta: no usable patch for $suggestedFileName" }
                    null
                }

            if (patched != null) {
                try {
                    emitAll(patched)
                    return@flow
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    Logger.w(e) { "Delta: patch failed for $suggestedFileName, downloading the whole asset" }
                }
            }

            emitAll(inner.download(githubUrl, suggestedFileName, identity))
        }
}
