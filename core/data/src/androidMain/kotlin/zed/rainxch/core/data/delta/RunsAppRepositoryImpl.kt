package zed.rainxch.core.data.delta

import co.touchlab.kermit.Logger
import java.io.File
import java.io.IOException
import java.net.InetSocketAddress
import java.net.Proxy
import java.time.Instant
import java.time.ZoneId
import java.util.concurrent.TimeUnit
import java.util.zip.ZipFile
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import okhttp3.OkHttpClient
import okhttp3.Request
import zed.rainxch.core.data.BuildKonfig
import zed.rainxch.core.data.network.ProxyManager
import zed.rainxch.core.data.services.FileLocationsProvider
import zed.rainxch.core.domain.model.settings.ProxyConfig
import zed.rainxch.core.domain.model.settings.ProxyScope
import zed.rainxch.core.domain.repository.DeltaAppRequest
import zed.rainxch.core.domain.repository.DeltaRepository
import zed.rainxch.core.domain.repository.DeltaStatus
import zed.rainxch.core.domain.repository.RunsAppPhase
import zed.rainxch.core.domain.repository.RunsAppRepository
import zed.rainxch.core.domain.repository.RunsAppState
import zed.rainxch.core.domain.system.InstallOutcome
import zed.rainxch.core.domain.system.Installer
import zed.rainxch.core.domain.system.PackageMonitor

@Serializable
private data class StoredRunsState(
    val token: String = "",
    val installedRunId: Long? = null,
    val packageName: String = "",
    val installedVersion: String = "",
    val pendingVersion: String = "",
    val pendingRunId: Long? = null,
)

@Serializable
private data class RunInfo(
    val id: Long = 0L,
    val run_number: Int = 0,
    val display_title: String = "",
    val created_at: String = "",
)

@Serializable
private data class RunsListDto(
    val workflow_runs: List<RunInfo> = emptyList(),
)

@Serializable
private data class ArtInfo(
    val id: Long = 0L,
    val name: String = "",
    val size_in_bytes: Long = 0L,
    val expired: Boolean = false,
)

@Serializable
private data class ArtListDto(
    val artifacts: List<ArtInfo> = emptyList(),
)

/**
 * The one app that ships via Actions artifacts instead of Releases (conch-6/dsh-Go). Newest
 * successful run = latest build; its artifact is a zip with the APK inside. Updating goes through
 * the same delta workflow as the library apps — the artifact zip URL is handed over as old/new
 * "asset" and the workflow unzips it — or falls back to downloading the whole zip.
 */
class RunsAppRepositoryImpl(
    private val files: FileLocationsProvider,
    private val packageMonitor: PackageMonitor,
    private val installer: Installer,
    private val deltaRepository: DeltaRepository,
) : RunsAppRepository {
    private val json = Json { ignoreUnknownKeys = true }
    private val lock = Mutex()

    private val _state = MutableStateFlow(RunsAppState(repo = REPO))

    private val stateFile: File? by lazy {
        runCatching { File(files.appDownloadsDir(), STATE_FILE_NAME) }.getOrNull()
    }

    // Guarded by [lock]; read without it only as a snapshot.
    @Volatile
    private var stored: StoredRunsState = loadStored()

    override fun observeState(): Flow<RunsAppState> = _state

    override suspend fun refresh() {
        try {
            val runs = successfulRuns()
            val latest = runs.firstOrNull()
            if (latest == null) {
                publish { it.copy(message = "") }
                return
            }
            val artifact =
                firstArtifact(latest.id)
                    ?: run {
                        publish { it.copy(message = "最新构建没有产物") }
                        return
                    }
            reconcilePendingInstall()
            val installed = installedInfo()
            publish {
                it.copy(
                    latestRunId = latest.id,
                    latestRunNumber = latest.run_number,
                    latestTitle = latest.display_title,
                    latestDate = formatDate(latest.created_at),
                    artifactName = artifact.name,
                    artifactSizeBytes = artifact.size_in_bytes,
                    installedVersion = installed?.versionName ?: "",
                    installedRunNumber =
                        runs.firstOrNull { run -> run.id == stored.installedRunId }?.run_number ?: 0,
                    message = "",
                )
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            Logger.w(e) { "RunsApp: refresh failed" }
            publish { it.copy(message = "检查失败：${e.message ?: ""}") }
        }
    }

    override suspend fun update() {
        if (_state.value.busy) return
        setState { it.copy(busy = true, phase = RunsAppPhase.CHECKING, progressPercent = null, message = "") }
        try {
            val runs = successfulRuns()
            val latest =
                runs.firstOrNull() ?: error("没有成功的构建")
            val latestArtifact =
                firstArtifact(latest.id) ?: error("最新构建没有产物")
            val installed = installedInfo()
            if (installed != null && stored.installedRunId == latest.id) {
                setState { it.copy(busy = false, phase = RunsAppPhase.IDLE) }
                return
            }

            installer.ensurePermissionsOrThrow("apk")
            val fileName = "dsh-go-${latest.run_number}.apk"

            var done = false
            if (installed != null) {
                val oldRun = runs.firstOrNull { it.id == stored.installedRunId }
                val sha =
                    deltaRepository.installedApkSha256(installed.packageName)
                if (oldRun != null && sha != null) {
                    val oldArtifact = firstArtifact(oldRun.id)
                    if (oldArtifact != null) {
                        done = deltaInstall(oldArtifact, latestArtifact, installed.packageName, sha, fileName, latest.id)
                    }
                }
            }
            if (!done) {
                fullInstall(latestArtifact, fileName, latest.id)
            }
        } catch (e: CancellationException) {
            setState { it.copy(busy = false, phase = RunsAppPhase.IDLE) }
            throw e
        } catch (e: Exception) {
            Logger.w(e) { "RunsApp: update failed" }
            setState { it.copy(busy = false, phase = RunsAppPhase.FAILED, message = e.message ?: "") }
        }
    }

    override suspend fun setToken(token: String) {
        lock.withLock {
            stored = stored.copy(token = token.trim())
            save(stored)
        }
        publish { it.copy(hasToken = token().isNotEmpty()) }
    }

    // Installs via the shared delta workflow; true when the merged APK went to the installer.
    private suspend fun deltaInstall(
        oldArtifact: ArtInfo,
        latestArtifact: ArtInfo,
        packageName: String,
        sha256: String,
        fileName: String,
        runId: Long,
    ): Boolean {
        setState { it.copy(phase = RunsAppPhase.DELTA_WAITING) }
        val oldUrl = "$DSH_GITHUB_API/actions/artifacts/${oldArtifact.id}/zip"
        val newUrl = "$DSH_GITHUB_API/actions/artifacts/${latestArtifact.id}/zip"
        val reason =
            deltaRepository.start(
                listOf(
                    DeltaAppRequest(
                        packageName = packageName,
                        oldUrl = oldUrl,
                        newUrl = newUrl,
                        oldSha256 = sha256,
                    ),
                ),
            )
        if (reason != null) {
            Logger.w { "RunsApp: delta dispatch rejected: $reason" }
            return false
        }
        if (!awaitPatchReady(newUrl)) return false
        val flow =
            deltaRepository.patchedDownload(newUrl, fileName) ?: return false
        setState { it.copy(phase = RunsAppPhase.DOWNLOADING) }
        flow.collect { progress ->
            progress.percent?.let { percent ->
                setState { it.copy(progressPercent = percent) }
            }
        }
        // 到这里都算"增量路线成功"：交给安装器（无论系统弹窗还是静默装）后不再整包兜底。
        launchInstall(fileName, runId)
        return true
    }

    private suspend fun fullInstall(
        artifact: ArtInfo,
        fileName: String,
        runId: Long,
    ) {
        setState { it.copy(phase = RunsAppPhase.DOWNLOADING) }
        val dir = File(files.appDownloadsDir())
        val zipFile = File(dir, "$fileName.zip")
        try {
            downloadArtifactZip(artifact.id, artifact.size_in_bytes, zipFile) { percent ->
                setState { it.copy(progressPercent = percent) }
            }
            val target = File(dir, fileName)
            extractApk(zipFile, target)
            launchInstall(fileName, runId)
        } finally {
            zipFile.delete()
        }
    }

    private suspend fun launchInstall(
        fileName: String,
        runId: Long,
    ): Boolean {
        setState { it.copy(phase = RunsAppPhase.INSTALLING, progressPercent = null) }
        val path = File(files.appDownloadsDir(), fileName).path
        val info = installer.getApkInfoExtractor().extractPackageInfo(path)
        val versionName = info?.versionName ?: ""
        val outcome = installer.install(path, "apk")
        if (outcome != InstallOutcome.COMPLETED && outcome != InstallOutcome.DELEGATED_TO_SYSTEM) {
            setState { it.copy(busy = false, phase = RunsAppPhase.FAILED, message = "安装器拒绝了这个 APK") }
            return true
        }
        if (outcome == InstallOutcome.COMPLETED) {
            lock.withLock {
                stored =
                    stored.copy(
                        installedRunId = runId,
                        packageName = info?.packageName ?: stored.packageName,
                        installedVersion = versionName,
                        pendingVersion = versionName,
                        pendingRunId = runId,
                    )
                save(stored)
            }
            publish {
                it.copy(
                    busy = false,
                    phase = RunsAppPhase.IDLE,
                    installedVersion = versionName,
                )
            }
            return true
        }
        // Handed to the system installer: the version check on the next refresh decides whether
        // the update really landed.
        lock.withLock {
            stored = stored.copy(pendingVersion = versionName, pendingRunId = runId)
            save(stored)
        }
        setState {
            it.copy(busy = false, phase = RunsAppPhase.IDLE, message = "已交给系统安装，装好后打开应用看看")
        }
        return false
    }

    // A delegated install may outlive this flow; when the device finally runs the recorded
    // version, the recorded run becomes the installed one.
    private suspend fun reconcilePendingInstall() {
        val pending = stored.pendingRunId ?: return
        val pendingVersion = stored.pendingVersion
        if (pendingVersion.isBlank()) return
        val info = installedInfo() ?: return
        if (info.versionName == pendingVersion) {
            lock.withLock {
                stored =
                    stored.copy(
                        installedRunId = pending,
                        installedVersion = info.versionName,
                        pendingVersion = "",
                        pendingRunId = null,
                    )
                save(stored)
            }
        }
    }

    private suspend fun awaitPatchReady(newUrl: String): Boolean {
        val deadline = System.currentTimeMillis() + PATCH_TIMEOUT_MS
        while (System.currentTimeMillis() < deadline) {
            deltaRepository.refreshStatus()
            val status = deltaRepository.observeState().first().status
            when (status) {
                DeltaStatus.READY -> return true
                DeltaStatus.FAILED -> return false
                else -> Unit
            }
            delay(PATCH_POLL_MS)
        }
        return false
    }

    private suspend fun successfulRuns(): List<RunInfo> =
        decode<RunsListDto>(get("actions/runs?status=success&per_page=10")).workflow_runs

    private suspend fun firstArtifact(runId: Long): ArtInfo? =
        decode<ArtListDto>(get("actions/runs/$runId/artifacts?per_page=100"))
            .artifacts
            .firstOrNull { !it.expired }

    private suspend fun installedInfo() =
        stored.packageName.takeIf { it.isNotBlank() }?.let { packageName ->
            packageMonitor.getInstalledPackageInfo(packageName)?.takeIf { it.isInstalled }
        }

    private suspend fun get(path: String): String {
        val builder =
            Request
                .Builder()
                .url("$DSH_GITHUB_API/$path")
                .header("Accept", "application/vnd.github+json")
        token().takeIf { it.isNotBlank() }?.let { builder.header("Authorization", "Bearer $it") }
        return call(builder.get().build(), ProxyScope.DISCOVERY).use { response ->
            if (!response.isSuccessful) throw IOException("HTTP ${response.code}")
            response.body.string()
        }
    }

    private suspend fun downloadArtifactZip(
        artifactId: Long,
        sizeBytes: Long,
        into: File,
        onProgress: suspend (Int) -> Unit,
    ) {
        val request =
            Request
                .Builder()
                .url("$DSH_GITHUB_API/actions/artifacts/$artifactId/zip")
                .header("Authorization", "Bearer ${token()}")
                .get()
                .build()
        call(request, ProxyScope.DOWNLOAD).use { response ->
            if (!response.isSuccessful) throw IOException("HTTP ${response.code}")
            val total = sizeBytes.takeIf { it > 0L }
            var done = 0L
            var lastReported = 0L
            response.body.byteStream().use { input ->
                into.outputStream().use { output ->
                    val buffer = ByteArray(IO_BUFFER_BYTES)
                    while (true) {
                        currentCoroutineContext().ensureActive()
                        val read = input.read(buffer)
                        if (read <= 0) break
                        output.write(buffer, 0, read)
                        done += read
                        val percent = percentOf(done, total)
                        if (percent != null && percent > lastReported) {
                            onProgress(percent)
                            lastReported = percent
                        }
                    }
                    onProgress(lastReported)
                }
            }
        }
    }

    private fun extractApk(
        zipFile: File,
        into: File,
    ) {
        ZipFile(zipFile).use { zip ->
            val entry =
                zip.entries().asSequence()
                    .firstOrNull { !it.isDirectory && it.name.endsWith(".apk", ignoreCase = true) }
                    ?: error("产物 zip 里没有 APK")
            into.outputStream().use { output ->
                zip.getInputStream(entry).use { it.copyTo(output) }
            }
        }
    }

    private suspend fun call(
        request: Request,
        scope: ProxyScope,
    ): okhttp3.Response =
        withContext(Dispatchers.IO) {
            buildClient(ProxyManager.currentConfig(scope)).newCall(request).execute()
        }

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

    private fun token(): String = stored.token.ifBlank { BuildKonfig.DELTA_GITHUB_TOKEN.trim() }

    private fun setState(reducer: (RunsAppState) -> RunsAppState) {
        _state.update(reducer)
    }

    private fun publish(reducer: (RunsAppState) -> RunsAppState = { it }) {
        _state.update { reducer(it.copy(hasToken = token().isNotEmpty())) }
    }

    private fun save(state: StoredRunsState) {
        stored = state
        stateFile?.let { file ->
            runCatching { file.writeText(json.encodeToString(StoredRunsState.serializer(), state)) }
                .onFailure { Logger.w(it) { "RunsApp: could not persist the state" } }
        }
    }

    private fun loadStored(): StoredRunsState =
        try {
            val file = File(files.appDownloadsDir(), STATE_FILE_NAME)
            if (file.exists()) {
                json.decodeFromString(StoredRunsState.serializer(), file.readText())
            } else {
                StoredRunsState()
            }
        } catch (e: Exception) {
            StoredRunsState()
        }

    private fun formatDate(value: String): String =
        runCatching {
            Instant.parse(value).atZone(ZoneId.systemDefault()).toLocalDate().toString()
        }.getOrDefault("")

    private fun percentOf(
        done: Long,
        total: Long?,
    ): Int? = total?.takeIf { it > 0L }?.let { (done * 100 / it).toInt().coerceIn(0, 100) }

    private companion object {
        const val REPO = "conch-6/dsh-Go"
        const val DSH_GITHUB_API = "https://api.github.com/repos/$REPO"
        const val STATE_FILE_NAME = ".runs-app-state.json"
        const val IO_BUFFER_BYTES = 64 * 1024
        const val PATCH_POLL_MS = 10_000L
        const val PATCH_TIMEOUT_MS = 25 * 60_000L
    }
}
