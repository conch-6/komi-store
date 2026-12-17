package zed.rainxch.core.data.delta

import co.touchlab.kermit.Logger
import com.github.sisong.HPatch
import java.io.File
import java.io.IOException
import java.net.InetSocketAddress
import java.net.Proxy
import java.time.Instant
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import java.util.concurrent.TimeUnit
import java.util.zip.ZipFile
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOn
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.addJsonObject
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonObject
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.Response
import zed.rainxch.core.data.BuildKonfig
import zed.rainxch.core.data.network.ProxyManager
import zed.rainxch.core.data.services.FileLocationsProvider
import zed.rainxch.core.domain.model.installation.DownloadProgress
import zed.rainxch.core.domain.model.settings.ProxyConfig
import zed.rainxch.core.domain.model.settings.ProxyScope
import zed.rainxch.core.domain.network.DigestVerifier
import zed.rainxch.core.domain.repository.DeltaAppRequest
import zed.rainxch.core.domain.repository.DeltaRepository
import zed.rainxch.core.domain.repository.DeltaState
import zed.rainxch.core.domain.repository.DeltaStatus
import zed.rainxch.core.domain.system.PackageMonitor

@Serializable
private data class StoredTarget(
    val packageName: String,
    val newUrl: String,
)

@Serializable
private data class StoredArtifact(
    val packageName: String,
    val id: Long,
    val sizeBytes: Long,
)

@Serializable
private data class StoredState(
    val runId: Long? = null,
    // When the dispatch was accepted, by GitHub's own clock.
    val submittedAtEpochSeconds: Long? = null,
    val targets: List<StoredTarget> = emptyList(),
    val artifacts: List<StoredArtifact> = emptyList(),
    val status: String = DeltaStatus.IDLE.name,
)

@Serializable
private data class RunsDto(
    val workflow_runs: List<RunDto> = emptyList(),
)

@Serializable
private data class RunDto(
    val id: Long = 0L,
    val status: String = "",
    val conclusion: String? = null,
    val created_at: String = "",
)

@Serializable
private data class ArtifactsDto(
    val artifacts: List<ArtifactDto> = emptyList(),
)

@Serializable
private data class ArtifactDto(
    val id: Long = 0L,
    val name: String = "",
    val size_in_bytes: Long = 0L,
    val expired: Boolean = false,
)

// info.json as the delta workflow writes it next to every patch.
@Serializable
private data class PatchInfo(
    val id: String = "",
    val oldUrl: String = "",
    val newUrl: String = "",
    val oldSha256: String = "",
    val newSha256: String = "",
    val patchSha256: String = "",
    val patchSize: Long = 0L,
)

/**
 * Talks to the "delta" GitHub Actions workflow (conch-6/delta): one dispatch carries every
 * updatable app, each job diffs its APK pair and uploads one artifact named after the package.
 */
class DeltaRepositoryImpl(
    private val files: FileLocationsProvider,
    private val packageMonitor: PackageMonitor,
    private val digestVerifier: DigestVerifier,
    private val appScope: CoroutineScope,
) : DeltaRepository {
    private val json = Json { ignoreUnknownKeys = true }
    private val lock = Mutex()

    private val _state = MutableStateFlow(DeltaState())

    private val stateFile: File? by lazy {
        runCatching { File(files.appDownloadsDir(), STATE_FILE_NAME) }.getOrNull()
    }

    // Guarded by [lock]; read without it only as a snapshot.
    @Volatile
    private var stored: StoredState = loadStored()

    init {
        publish()
    }

    override fun observeState(): Flow<DeltaState> = _state

    override suspend fun refreshStatus() {
        if (token().isEmpty()) {
            Logger.w { "Delta: this build has no GitHub token" }
            publish()
            return
        }
        val snapshot = stored
        if (snapshot.runId == null && snapshot.status != DeltaStatus.RUNNING.name) {
            publish()
            return
        }

        _state.update { it.copy(isBusy = true) }
        try {
            lock.withLock {
                var current = stored
                if (current.runId == null) {
                    // The dispatch was accepted but the run was not visible yet.
                    val latest = latestRun()
                    val submitted = current.submittedAtEpochSeconds
                    if (latest == null || submitted == null ||
                        latest.createdAtEpochSeconds() < submitted - RUN_CAPTURE_TOLERANCE_SECONDS
                    ) {
                        return@withLock
                    }
                    current = current.copy(runId = latest.id)
                }

                val run = decode<RunDto>(fetchJson("actions/runs/${current.runId}"))
                if (run.status == "completed") {
                    val tracked = current.targets.map { it.packageName }.toSet()
                    val produced =
                        decode<ArtifactsDto>(fetchJson("actions/runs/${run.id}/artifacts?per_page=100"))
                            .artifacts
                            .filter { it.name in tracked && !it.expired }
                    current =
                        current.copy(
                            status =
                                if (produced.isEmpty()) {
                                    DeltaStatus.FAILED.name
                                } else {
                                    DeltaStatus.READY.name
                                },
                            artifacts =
                                produced.map {
                                    StoredArtifact(packageName = it.name, id = it.id, sizeBytes = it.size_in_bytes)
                                },
                        )
                }
                save(current)
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            // Keep the last known status: a flaky request must not turn a ready patch into "failed".
            Logger.w(e) { "Delta: could not refresh the workflow status" }
        } finally {
            _state.update { it.copy(isBusy = false) }
            publish()
        }
    }

    override suspend fun start(requests: List<DeltaAppRequest>): String? {
        if (token().isEmpty()) return "no token"
        _state.update { it.copy(isSubmitting = true) }
        try {
            val apps =
                buildJsonArray {
                    for (item in requests) {
                        addJsonObject {
                            put("id", item.packageName)
                            put("oldUrl", item.oldUrl)
                            put("newUrl", item.newUrl)
                            put("oldSha256", item.oldSha256)
                            put("oldTag", item.oldTag)
                            put("oldRepo", item.oldRepo)
                            put("oldAssetName", item.oldAssetName)
                        }
                    }
                }
            val body =
                buildJsonObject {
                    put("ref", "main")
                    putJsonObject("inputs") {
                        put("apps", apps.toString())
                        put("title", "komi: ${requests.size} 个应用")
                    }
                }
            val request =
                Request.Builder()
                    .url("$API/actions/workflows/delta.yml/dispatches")
                    .header("Authorization", "Bearer ${token()}")
                    .header("Accept", "application/vnd.github+json")
                    .post(body.toString().toRequestBody(JSON_MEDIA))
                    .build()
            val serverDate =
                call(request, ProxyScope.DISCOVERY).use { response ->
                    if (!response.isSuccessful) throw IOException("HTTP ${response.code}")
                    response.header("Date")
                }
            val submittedAt = serverDate?.let(::parseHttpDate) ?: (System.currentTimeMillis() / 1000L)

            lock.withLock {
                save(
                    StoredState(
                        submittedAtEpochSeconds = submittedAt,
                        targets = requests.map { StoredTarget(it.packageName, it.newUrl) },
                        status = DeltaStatus.RUNNING.name,
                    ),
                )
            }
            appScope.launch { captureRunId() }
            return null
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            Logger.w(e) { "Delta: dispatch failed" }
            return e.message ?: "request failed"
        } finally {
            _state.update { it.copy(isSubmitting = false) }
        }
    }

    override suspend fun installedApkSha256(packageName: String): String? =
        try {
            val apkPath = packageMonitor.getInstalledPackageInfo(packageName)?.apkPath ?: return null
            sha256Of(apkPath)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            Logger.w(e) { "Delta: cannot hash the installed APK of $packageName" }
            null
        }

    override suspend fun patchedDownload(
        newUrl: String,
        suggestedFileName: String?,
    ): Flow<DownloadProgress>? {
        val snapshot = stored
        if (suggestedFileName.isNullOrBlank() || snapshot.status != DeltaStatus.READY.name) {
            return null
        }
        val packageName = snapshot.targets.firstOrNull { it.newUrl == newUrl }?.packageName ?: return null
        val artifact = snapshot.artifacts.firstOrNull { it.packageName == packageName } ?: return null

        return flow {
            val dir = File(files.appDownloadsDir())
            val zipFile = File(dir, "$suggestedFileName.delta.zip")
            val patchFile = File(dir, "$suggestedFileName.delta.hdiff")
            val mergedFile = File(dir, "$suggestedFileName.delta.apk")
            try {
                downloadArtifact(artifact.id, artifact.sizeBytes, zipFile, token()) { done, total ->
                    emit(DownloadProgress(done, total, percentOf(done, total)))
                }
                val info =
                    applyDeltaPatch(zipFile, patchFile, mergedFile, packageName, suggestedFileName, newUrl)
                emit(DownloadProgress(info.patchSize, info.patchSize, 100))
            } finally {
                zipFile.delete()
                patchFile.delete()
                mergedFile.delete()
            }
        }.flowOn(Dispatchers.IO)
    }

    override suspend fun patchedDownloadFromArtifact(
        artifactId: Long,
        packageName: String,
        suggestedFileName: String,
        token: String,
    ): Flow<DownloadProgress>? {
        if (suggestedFileName.isBlank()) return null
        return flow {
            val dir = File(files.appDownloadsDir())
            val zipFile = File(dir, "$suggestedFileName.delta.zip")
            val patchFile = File(dir, "$suggestedFileName.delta.hdiff")
            val mergedFile = File(dir, "$suggestedFileName.delta.apk")
            try {
                downloadArtifact(artifactId, 0L, zipFile, token) { done, total ->
                    emit(DownloadProgress(done, total, percentOf(done, total)))
                }
                val info =
                    applyDeltaPatch(zipFile, patchFile, mergedFile, packageName, suggestedFileName, expectedNewUrl = null)
                emit(DownloadProgress(info.patchSize, info.patchSize, 100))
            } finally {
                zipFile.delete()
                patchFile.delete()
                mergedFile.delete()
            }
        }.flowOn(Dispatchers.IO)
    }

    private suspend fun applyDeltaPatch(
        zipFile: File,
        patchFile: File,
        mergedFile: File,
        packageName: String,
        suggestedFileName: String,
        expectedNewUrl: String?,
    ): PatchInfo {
        val info = unzipPatch(zipFile, patchFile)
        check(info.id == packageName && (expectedNewUrl == null || info.newUrl == expectedNewUrl)) {
            "patch targets another asset"
        }
        check(sha256Of(patchFile.path) == info.patchSha256.lowercase()) { "patch checksum mismatch" }

        val installedApk =
            packageMonitor.getInstalledPackageInfo(packageName)?.apkPath
                ?: error("installed APK is not readable")
        check(sha256Of(installedApk) == info.oldSha256.lowercase()) {
            "the installed app is not the build the patch was diffed against"
        }

        Logger.i { "Delta: merging patch into $suggestedFileName (${info.patchSize} bytes)" }
        check(HPatch.patch(installedApk, patchFile.path, mergedFile.path) == 0) { "patch failed" }
        check(sha256Of(mergedFile.path) == info.newSha256.lowercase()) { "merged APK mismatch" }

        val target = File(files.appDownloadsDir(), suggestedFileName)
        target.delete()
        check(mergedFile.renameTo(target)) { "cannot move the merged APK into place" }
        return info
    }

    private suspend fun captureRunId() {
        repeat(RUN_CAPTURE_ATTEMPTS) {
            delay(RUN_CAPTURE_DELAY_MS)
            try {
                val latest = latestRun() ?: return
                lock.withLock {
                    val current = stored
                    val submitted = current.submittedAtEpochSeconds
                    if (current.runId != null ||
                        submitted == null ||
                        latest.createdAtEpochSeconds() < submitted - RUN_CAPTURE_TOLERANCE_SECONDS
                    ) {
                        return@withLock
                    }
                    save(current.copy(runId = latest.id))
                }
                return
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                Logger.w(e) { "Delta: run not visible yet" }
            }
        }
    }

    private suspend fun latestRun(): RunDto? =
        decode<RunsDto>(fetchJson("actions/workflows/delta.yml/runs?per_page=1")).workflow_runs.firstOrNull()

    private suspend fun downloadArtifact(
        artifactId: Long,
        sizeBytes: Long,
        into: File,
        token: String,
        onProgress: suspend (Long, Long?) -> Unit,
    ) {
        val request =
            Request.Builder()
                .url("$API/actions/artifacts/$artifactId/zip")
                .header("Authorization", "Bearer $token")
                .get()
                .build()
        call(request, ProxyScope.DOWNLOAD).use { response ->
            if (!response.isSuccessful) throw IOException("HTTP ${response.code}")
            val body = response.body
            val declared = body.contentLength()
            val total =
                when {
                    declared > 0L -> declared
                    sizeBytes > 0L -> sizeBytes
                    else -> null
                }
            var done = 0L
            var lastReported = 0L
            body.byteStream().use { input ->
                into.outputStream().use { output ->
                    val buffer = ByteArray(IO_BUFFER_BYTES)
                    while (true) {
                        currentCoroutineContext().ensureActive()
                        val read = input.read(buffer)
                        if (read <= 0) break
                        output.write(buffer, 0, read)
                        done += read
                        if (done - lastReported >= PROGRESS_STEP_BYTES) {
                            onProgress(done, total)
                            lastReported = done
                        }
                    }
                }
            }
            onProgress(done, done)
        }
    }

    private fun unzipPatch(
        zipFile: File,
        patchFile: File,
    ): PatchInfo {
        ZipFile(zipFile).use { zip ->
            val infoEntry = zip.getEntry("info.json") ?: error("artifact has no info.json")
            val patchEntry = zip.getEntry("patch.hdiff") ?: error("artifact has no patch.hdiff")
            patchFile.outputStream().use { output ->
                zip.getInputStream(patchEntry).use { it.copyTo(output) }
            }
            val infoText = zip.getInputStream(infoEntry).use { it.readBytes().decodeToString() }
            return json.decodeFromString(PatchInfo.serializer(), infoText)
        }
    }

    private suspend fun fetchJson(path: String): String {
        val request =
            Request.Builder()
                .url("$API/$path")
                .header("Authorization", "Bearer ${token()}")
                .header("Accept", "application/vnd.github+json")
                .get()
                .build()
        return call(request, ProxyScope.DISCOVERY).use { response ->
            if (!response.isSuccessful) throw IOException("HTTP ${response.code}")
            response.body.string()
        }
    }

    private suspend fun call(
        request: Request,
        scope: ProxyScope,
    ): Response =
        withContext(Dispatchers.IO) {
            buildClient(ProxyManager.currentConfig(scope)).newCall(request).execute()
        }

    // Follows the app's proxy setting for that scope; no cached client because it is used sparingly.
    private fun buildClient(config: ProxyConfig): OkHttpClient =
        OkHttpClient
            .Builder()
            .connectTimeout(30, TimeUnit.SECONDS)
            .readTimeout(60, TimeUnit.SECONDS)
            .apply {
                when (config) {
                    is ProxyConfig.Http -> proxy(Proxy(Proxy.Type.HTTP, InetSocketAddress(config.host, config.port)))
                    is ProxyConfig.Socks -> proxy(Proxy(Proxy.Type.SOCKS, InetSocketAddress(config.host, config.port)))
                    is ProxyConfig.None -> proxy(Proxy.NO_PROXY)
                    ProxyConfig.System -> Unit
                }
            }.build()

    private inline fun <reified T> decode(text: String): T = json.decodeFromString(text)

    private suspend fun sha256Of(path: String): String? =
        digestVerifier.computeSha256(path)?.removePrefix("sha256:")?.lowercase()

    private fun token(): String = BuildKonfig.DELTA_GITHUB_TOKEN.trim()

    // Must run under [lock].
    private fun save(state: StoredState) {
        stored = state
        stateFile?.let { file ->
            runCatching { file.writeText(json.encodeToString(StoredState.serializer(), state)) }
                .onFailure { Logger.w(it) { "Delta: could not persist the state" } }
        }
        publish()
    }

    private fun loadStored(): StoredState =
        try {
            val file = File(files.appDownloadsDir(), STATE_FILE_NAME)
            if (file.exists()) {
                json.decodeFromString(StoredState.serializer(), file.readText())
            } else {
                StoredState()
            }
        } catch (e: Exception) {
            StoredState()
        }

    private fun publish() {
        val snapshot = stored
        _state.update {
            it.copy(
                status = runCatching { DeltaStatus.valueOf(snapshot.status) }.getOrDefault(DeltaStatus.IDLE),
                hasToken = token().isNotEmpty(),
                readyCount = snapshot.artifacts.size,
            )
        }
    }

    private fun RunDto.createdAtEpochSeconds(): Long =
        runCatching { Instant.parse(created_at).epochSecond }.getOrDefault(0L)

    private fun parseHttpDate(value: String): Long? =
        runCatching {
            ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant().epochSecond
        }.getOrNull()

    private fun percentOf(
        done: Long,
        total: Long?,
    ): Int? = total?.takeIf { it > 0L }?.let { (done * 100 / it).toInt().coerceIn(0, 100) }

    private companion object {
        const val API = "https://api.github.com/repos/conch-6/delta"
        const val STATE_FILE_NAME = ".delta-state.json"
        val JSON_MEDIA = "application/json; charset=utf-8".toMediaType()
        const val RUN_CAPTURE_ATTEMPTS = 5
        const val RUN_CAPTURE_DELAY_MS = 2_000L
        const val RUN_CAPTURE_TOLERANCE_SECONDS = 60L
        const val IO_BUFFER_BYTES = 64 * 1024
        const val PROGRESS_STEP_BYTES = 512L * 1024L
    }
}
