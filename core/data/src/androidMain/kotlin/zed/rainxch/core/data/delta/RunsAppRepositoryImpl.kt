package zed.rainxch.core.data.delta

import co.touchlab.kermit.Logger
import java.io.File
import java.io.IOException
import java.net.InetSocketAddress
import java.net.Proxy
import java.time.Instant
import java.time.ZoneId
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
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
import zed.rainxch.core.data.data_source.TokenStore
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

private data class RunsAppConfig(
    val repo: String,
    val filePrefix: String,
    val packageName: String,
)

@Serializable
private data class RepoInstall(
    val installedRunId: Long? = null,
    val packageName: String = "",
    val installedVersion: String = "",
    val pendingVersion: String = "",
    val pendingRunId: Long? = null,
)

@Serializable
private data class StoredRunsState(
    val token: String = "",
    // Single-repo era fields; migrated into [installed] on load.
    val legacyInstalledRunId: Long? = null,
    val legacyPackageName: String = "",
    val legacyInstalledVersion: String = "",
    val legacyPendingVersion: String = "",
    val legacyPendingRunId: Long? = null,
    val installed: Map<String, RepoInstall> = emptyMap(),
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
 * Apps that ship via Actions artifacts instead of Releases. Newest successful run = latest build;
 * its artifact is a zip with the APK inside. Updating goes through the same delta workflow as the
 * library apps — the artifact zip URL is handed over as old/new "asset" and the workflow unzips
 * it. No full-zip fallback: the tracked apps are always installed on the device. Tokens resolve
 * as: manual override → the logged-in GitHub account token → the build-time PAT.
 */
class RunsAppRepositoryImpl(
    private val files: FileLocationsProvider,
    private val packageMonitor: PackageMonitor,
    private val installer: Installer,
    private val deltaRepository: DeltaRepository,
    private val tokenStore: TokenStore,
) : RunsAppRepository {
    private val json = Json { ignoreUnknownKeys = true }
    private val lock = Mutex()

    private val configs = CONFIGS

    private val _state =
        MutableStateFlow(configs.map { RunsAppState(repo = it.repo) })

    private val stateFile: File? by lazy {
        runCatching { File(files.appDownloadsDir(), STATE_FILE_NAME) }.getOrNull()
    }

    // Guarded by [lock]; read without it only as a snapshot.
    @Volatile
    private var stored: StoredRunsState = loadStored()

    override fun observeState(): Flow<List<RunsAppState>> = _state

    override suspend fun refresh() {
        val loaded = configs.map { config -> loadRepoState(config) }
        _state.update { current ->
            loaded.map { fresh ->
                val old = current.firstOrNull { it.repo == fresh.repo } ?: fresh
                if (old.busy) old else fresh
            }
        }
    }

    override suspend fun update(repo: String) {
        val config = configs.firstOrNull { it.repo == repo } ?: return
        if (_state.value.firstOrNull { it.repo == repo }?.busy == true) return
        setStateFor(repo) {
            it.copy(busy = true, phase = RunsAppPhase.CHECKING, progressPercent = null, message = "")
        }
        try {
            val runs = successfulRuns(repo)
            val latest = runs.firstOrNull() ?: error("没有成功的构建")
            val latestArtifact = firstArtifact(repo, latest.id) ?: error("最新构建没有产物")
            val install = stored.installed[repo]
            if (install?.installedRunId == latest.id) {
                setStateFor(repo) { it.copy(busy = false, phase = RunsAppPhase.IDLE) }
                return
            }
            val installed = installedInfo(config)
                ?: error("手机里没找到这个应用（${config.packageName}）")
            installer.ensurePermissionsOrThrow("apk")
            val fileName = "${config.filePrefix}-${latest.run_number}.apk"
            val sha =
                deltaRepository.installedApkSha256(installed.packageName)
                    ?: error("读不到已装应用的 APK")

            // 一律走增量：没有记录（或记录的构建已过期）就按新到旧逐个候选旧构建去试，
            // 算补丁的工作流会先核对已装包的 sha256，对不上就换下一个候选。
            val candidates =
                buildList {
                    install?.installedRunId?.let { add(it) }
                    runs.forEach { run -> if (run.id != latest.id) add(run.id) }
                }.distinct().take(4)
            for (runId in candidates) {
                val oldArtifact = firstArtifact(repo, runId) ?: continue
                if (deltaInstall(config, oldArtifact, latestArtifact, installed.packageName, sha, fileName, latest.id)) {
                    return
                }
            }
            error("增量没算成：已装版本对不上最近几次构建")
        } catch (e: CancellationException) {
            setStateFor(repo) { it.copy(busy = false, phase = RunsAppPhase.IDLE) }
            throw e
        } catch (e: Exception) {
            Logger.w(e) { "RunsApp: update of $repo failed" }
            setStateFor(repo) {
                it.copy(busy = false, phase = RunsAppPhase.FAILED, message = e.message ?: "")
            }
        }
    }

    private suspend fun loadRepoState(config: RunsAppConfig): RunsAppState {
        val base = _state.value.firstOrNull { it.repo == config.repo } ?: RunsAppState(repo = config.repo)
        return try {
            val runs = successfulRuns(config.repo)
            val latest =
                runs.firstOrNull()
                    ?: return base.copy(message = "还没有成功的构建")
            val artifact =
                firstArtifact(config.repo, latest.id)
                    ?: return base.copy(message = "最新构建没有产物")
            reconcilePendingInstall(config)
            val installed = installedInfo(config)
            val install = stored.installed[config.repo]
            base.copy(
                latestRunId = latest.id,
                latestRunNumber = latest.run_number,
                latestTitle = latest.display_title,
                latestDate = formatDate(latest.created_at),
                artifactName = artifact.name,
                artifactSizeBytes = artifact.size_in_bytes,
                installedVersion = installed?.versionName ?: "",
                installedRunNumber =
                    runs.firstOrNull { run -> run.id == install?.installedRunId }?.run_number ?: 0,
                message = "",
            )
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            Logger.w(e) { "RunsApp: refresh of ${config.repo} failed" }
            base.copy(message = "检查失败：${e.message ?: ""}")
        }
    }

    // Installs via the shared delta workflow; true when the update reached the installer, so the
    // caller must not fall back to the whole zip.
    private suspend fun deltaInstall(
        config: RunsAppConfig,
        oldArtifact: ArtInfo,
        latestArtifact: ArtInfo,
        packageName: String,
        sha256: String,
        fileName: String,
        runId: Long,
    ): Boolean {
        setStateFor(config.repo) { it.copy(phase = RunsAppPhase.DELTA_WAITING) }
        val oldUrl = "$GITHUB_API/${config.repo}/actions/artifacts/${oldArtifact.id}/zip"
        val newUrl = "$GITHUB_API/${config.repo}/actions/artifacts/${latestArtifact.id}/zip"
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
        val flow = deltaRepository.patchedDownload(newUrl, fileName) ?: return false
        setStateFor(config.repo) { it.copy(phase = RunsAppPhase.DOWNLOADING) }
        flow.collect { progress ->
            progress.percent?.let { percent ->
                setStateFor(config.repo) { it.copy(progressPercent = percent) }
            }
        }
        // 到这里都算"增量路线成功"：交给安装器（无论系统弹窗还是静默装）后不再整包兜底。
        launchInstall(config, fileName, runId)
        return true
    }

    private suspend fun launchInstall(
        config: RunsAppConfig,
        fileName: String,
        runId: Long,
    ) {
        setStateFor(config.repo) { it.copy(phase = RunsAppPhase.INSTALLING, progressPercent = null) }
        val path = File(files.appDownloadsDir(), fileName).path
        val info = installer.getApkInfoExtractor().extractPackageInfo(path)
        val versionName = info?.versionName ?: ""
        val outcome = installer.install(path, "apk")
        when (outcome) {
            InstallOutcome.COMPLETED -> {
                lock.withLock {
                    stored =
                        stored.copy(
                            installed =
                                stored.installed +
                                    (
                                        config.repo to RepoInstall(
                                            installedRunId = runId,
                                            packageName = info?.packageName ?: "",
                                            installedVersion = versionName,
                                            pendingVersion = versionName,
                                            pendingRunId = runId,
                                        )
                                    ),
                        )
                    save(stored)
                }
                setStateFor(config.repo) {
                    it.copy(busy = false, phase = RunsAppPhase.IDLE, installedVersion = versionName)
                }
            }

            else -> {
                // Handed to the system installer: the version check on the next refresh decides
                // whether the update really landed.
                lock.withLock {
                    stored =
                        stored.copy(
                            installed =
                                stored.installed +
                                    (
                                        config.repo to
                                            (stored.installed[config.repo] ?: RepoInstall()).copy(
                                                pendingVersion = versionName,
                                                pendingRunId = runId,
                                            )
                                    ),
                        )
                    save(stored)
                }
                setStateFor(config.repo) {
                    it.copy(busy = false, phase = RunsAppPhase.IDLE, message = "已交给系统安装，装好后打开应用看看")
                }
            }
        }
    }

    // A delegated install may outlive this flow; when the device finally runs the recorded
    // version, the recorded run becomes the installed one.
    private suspend fun reconcilePendingInstall(config: RunsAppConfig) {
        val install = stored.installed[config.repo] ?: return
        val pendingRunId = install.pendingRunId ?: return
        val pendingVersion = install.pendingVersion
        if (pendingVersion.isBlank()) return
        val info = installedInfo(config) ?: return
        if (info.versionName == pendingVersion) {
            lock.withLock {
                stored =
                    stored.copy(
                        installed =
                            stored.installed +
                                (
                                    config.repo to install.copy(
                                        installedRunId = pendingRunId,
                                        installedVersion = info.versionName,
                                        pendingVersion = "",
                                        pendingRunId = null,
                                    )
                                ),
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

    private suspend fun successfulRuns(repo: String): List<RunInfo> =
        decode<RunsListDto>(get(repo, "actions/runs?status=success&per_page=10")).workflow_runs

    private suspend fun firstArtifact(
        repo: String,
        runId: Long,
    ): ArtInfo? =
        decode<ArtListDto>(get(repo, "actions/runs/$runId/artifacts?per_page=100"))
            .artifacts
            .firstOrNull { !it.expired }

    // 这两个应用在目标设备上永远装着：没有存档记录时按已知包名直接找。
    private suspend fun installedInfo(config: RunsAppConfig) =
        (stored.installed[config.repo]?.packageName?.takeIf { it.isNotBlank() } ?: config.packageName)
            .let { packageName ->
                packageMonitor.getInstalledPackageInfo(packageName)?.takeIf { it.isInstalled }
            }

    private suspend fun get(
        repo: String,
        path: String,
    ): String {
        val builder =
            Request
                .Builder()
                .url("$GITHUB_API/$repo/$path")
                .header("Accept", "application/vnd.github+json")
        token().takeIf { it.isNotBlank() }?.let { builder.header("Authorization", "Bearer $it") }
        return withContext(Dispatchers.IO) {
            buildClient(ProxyManager.currentConfig(ProxyScope.DISCOVERY))
                .newCall(builder.get().build())
                .execute()
                .use { response ->
                    if (!response.isSuccessful) throw IOException("HTTP ${response.code}")
                    response.body.string()
                }
        }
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

    // 令牌三级回退：手动存过的 → 应用内 GitHub 登录的账号令牌 → 打包时内置的 PAT。
    private suspend fun token(): String {
        stored.token.trim().takeIf { it.isNotEmpty() }?.let { return it }
        tokenStore.currentToken()?.accessToken?.trim()?.takeIf { it.isNotEmpty() }?.let { return it }
        return BuildKonfig.DELTA_GITHUB_TOKEN.trim()
    }

    private fun setStateFor(
        repo: String,
        reducer: (RunsAppState) -> RunsAppState,
    ) {
        _state.update { list -> list.map { if (it.repo == repo) reducer(it) else it } }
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
            val raw =
                if (file.exists()) {
                    json.decodeFromString<StoredRunsState>(file.readText())
                } else {
                    StoredRunsState()
                }
            if (raw.installed.isEmpty() && raw.legacyInstalledRunId != null) {
                // 单仓库时代的存档：那会儿只记着 dsh-Go。
                raw.copy(
                    legacyInstalledRunId = null,
                    legacyPackageName = "",
                    legacyInstalledVersion = "",
                    legacyPendingVersion = "",
                    legacyPendingRunId = null,
                    installed =
                        mapOf(
                            DSH_GO_REPO to RepoInstall(
                                installedRunId = raw.legacyInstalledRunId,
                                packageName = raw.legacyPackageName,
                                installedVersion = raw.legacyInstalledVersion,
                                pendingVersion = raw.legacyPendingVersion,
                                pendingRunId = raw.legacyPendingRunId,
                            ),
                        ),
                )
            } else {
                raw.copy(
                    legacyInstalledRunId = null,
                    legacyPackageName = "",
                    legacyInstalledVersion = "",
                    legacyPendingVersion = "",
                    legacyPendingRunId = null,
                )
            }
        } catch (e: Exception) {
            StoredRunsState()
        }

    private fun formatDate(value: String): String =
        runCatching {
            Instant.parse(value).atZone(ZoneId.systemDefault()).toLocalDate().toString()
        }.getOrDefault("")

    private companion object {
        const val DSH_GO_REPO = "conch-6/dsh-Go"
        const val KOMI_REPO = "conch-6/komi-store"
        val CONFIGS =
            listOf(
                RunsAppConfig(repo = DSH_GO_REPO, filePrefix = "dsh-go", packageName = "io.github.ccch1mneyyy.dsh_app"),
                RunsAppConfig(repo = KOMI_REPO, filePrefix = "komi", packageName = "com.komi.teny"),
            )
        const val GITHUB_API = "https://api.github.com/repos"
        const val STATE_FILE_NAME = ".runs-app-state.json"
        const val PATCH_POLL_MS = 10_000L
        const val PATCH_TIMEOUT_MS = 25 * 60_000L
    }
}
