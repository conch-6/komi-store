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
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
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
import zed.rainxch.core.domain.repository.DeltaRepository
import zed.rainxch.core.domain.repository.RunsAppPhase
import zed.rainxch.core.domain.repository.RunsAppRepository
import zed.rainxch.core.domain.repository.RunsAppState
import zed.rainxch.core.domain.system.InstallOutcome
import zed.rainxch.core.domain.system.Installer
import zed.rainxch.core.domain.system.PackageMonitor

private data class RunsAppConfig(
    val app: String,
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
    val installedRunNumber: Int = 0,
    val pendingRunNumber: Int = 0,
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
    val name: String = "",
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

private data class DeltaMatch(
    val run: RunInfo,
    val sourceRunNumber: Int,
    val sourceRunId: Long,
)

/**
 * Apps that ship via Actions artifacts instead of Releases. The build workflow itself triggers a
 * delta run in conch-6/delta after every successful build; this repository only reads the delta
 * repo's runs, matches them by run name (<app>-<build run number>-<build run id>) and applies the
 * newest successful patch. No access to the source repos' Actions and no dispatching anymore.
 * Tokens resolve as: manual override -> logged-in GitHub account token -> build-time PAT.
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
        MutableStateFlow(configs.map { RunsAppState(app = it.app) })

    private val stateFile: File? by lazy {
        runCatching { File(files.appDownloadsDir(), STATE_FILE_NAME) }.getOrNull()
    }

    // Guarded by [lock]; read without it only as a snapshot.
    @Volatile
    private var stored: StoredRunsState = loadStored()

    override fun observeState(): Flow<List<RunsAppState>> = _state

    override suspend fun refresh() {
        val runs =
            try {
                successfulDeltaRuns()
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                Logger.w(e) { "RunsApp: could not read the delta runs" }
                _state.update { current ->
                    current.map { it.copy(message = "检查失败：${e.message ?: ""}") }
                }
                return
            }
        val loaded = configs.map { config -> loadRepoState(config, runs) }
        _state.update { current ->
            loaded.map { fresh ->
                val old = current.firstOrNull { it.app == fresh.app } ?: fresh
                if (old.busy) old else fresh
            }
        }
    }

    override suspend fun update(app: String) {
        val config = configs.firstOrNull { it.app == app } ?: return
        if (_state.value.firstOrNull { it.app == app }?.busy == true) return
        setStateFor(app) {
            it.copy(busy = true, phase = RunsAppPhase.CHECKING, progressPercent = null, message = "")
        }
        try {
            val runs = successfulDeltaRuns()
            val match =
                latestDeltaMatch(runs, config.app)
                    ?: error("没有成功的增量构建")
            val install = stored.installed[config.app]
            if (install?.installedRunId == match.sourceRunId) {
                setStateFor(app) { it.copy(busy = false, phase = RunsAppPhase.IDLE) }
                return
            }
            val artifact =
                firstArtifact(match.run.id, config.packageName)
                    ?: error("最新增量没有产物")
            val installed = installedInfo(config)
                ?: error("手机里没找到这个应用（${config.packageName}）")
            installer.ensurePermissionsOrThrow("apk")
            val fileName = "${config.filePrefix}-${match.sourceRunNumber}.apk"
            val sha =
                deltaRepository.installedApkSha256(installed.packageName)
                    ?: error("读不到已装应用的 APK")

            val flow =
                deltaRepository.patchedDownloadFromArtifact(
                    artifactId = artifact.id,
                    packageName = config.packageName,
                    suggestedFileName = fileName,
                    token = token(),
                ) ?: error("拿不到增量补丁")
            setStateFor(app) { it.copy(phase = RunsAppPhase.DOWNLOADING) }
            flow.collect { progress ->
                progress.percent?.let { percent ->
                    setStateFor(app) { it.copy(progressPercent = percent) }
                }
            }
            launchInstall(config, fileName, match.sourceRunNumber, match.sourceRunId)
        } catch (e: CancellationException) {
            setStateFor(app) { it.copy(busy = false, phase = RunsAppPhase.IDLE) }
            throw e
        } catch (e: Exception) {
            Logger.w(e) { "RunsApp: update of $app failed" }
            setStateFor(app) {
                it.copy(
                    busy = false,
                    phase = RunsAppPhase.FAILED,
                    message =
                        if (e.message?.contains("not the build the patch was diffed against") == true) {
                            "最新增量与手机已装版本对不上"
                        } else {
                            e.message ?: ""
                        },
                )
            }
        }
    }

    private suspend fun loadRepoState(
        config: RunsAppConfig,
        runs: List<RunInfo>,
    ): RunsAppState {
        val base = _state.value.firstOrNull { it.app == config.app } ?: RunsAppState(app = config.app)
        return try {
            val match =
                latestDeltaMatch(runs, config.app)
                    ?: return base.copy(
                        latestRunId = null,
                        latestRunNumber = 0,
                        latestTitle = "",
                        latestDate = "",
                        artifactName = "",
                        artifactSizeBytes = 0L,
                        message = "还没有成功的增量构建",
                    )
            val artifact =
                firstArtifact(match.run.id, config.packageName)
                    ?: return base.copy(
                        latestRunId = null,
                        latestRunNumber = 0,
                        latestTitle = "",
                        latestDate = "",
                        artifactName = "",
                        artifactSizeBytes = 0L,
                        message = "最新增量没有产物",
                    )
            reconcilePendingInstall(config)
            val installed = installedInfo(config)
            val install = stored.installed[config.app]
            base.copy(
                latestRunId = match.run.id,
                latestRunNumber = match.sourceRunNumber,
                latestTitle = match.run.display_title.ifBlank { match.run.name },
                latestDate = formatDate(match.run.created_at),
                artifactName = artifact.name,
                artifactSizeBytes = artifact.size_in_bytes,
                installedVersion = installed?.versionName ?: "",
                installedRunNumber = installedRunNumber(install, match),
                message = "",
            )
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            Logger.w(e) { "RunsApp: refresh of ${config.app} failed" }
            base.copy(message = "检查失败：${e.message ?: ""}")
        }
    }

    private suspend fun launchInstall(
        config: RunsAppConfig,
        fileName: String,
        sourceRunNumber: Int,
        sourceRunId: Long,
    ) {
        setStateFor(config.app) {
            it.copy(phase = RunsAppPhase.INSTALLING, progressPercent = null)
        }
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
                                        config.app to RepoInstall(
                                            installedRunId = sourceRunId,
                                            packageName = info?.packageName ?: "",
                                            installedVersion = versionName,
                                            pendingVersion = versionName,
                                            pendingRunId = sourceRunId,
                                            installedRunNumber = sourceRunNumber,
                                            pendingRunNumber = sourceRunNumber,
                                        )
                                    ),
                        )
                    save(stored)
                }
                setStateFor(config.app) {
                    it.copy(
                        busy = false,
                        phase = RunsAppPhase.IDLE,
                        installedVersion = versionName,
                        installedRunNumber = sourceRunNumber,
                    )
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
                                        config.app to
                                            (stored.installed[config.app] ?: RepoInstall()).copy(
                                                pendingVersion = versionName,
                                                pendingRunId = sourceRunId,
                                                pendingRunNumber = sourceRunNumber,
                                            )
                                    ),
                        )
                    save(stored)
                }
                setStateFor(config.app) {
                    it.copy(
                        busy = false,
                        phase = RunsAppPhase.IDLE,
                        message = "已交给系统安装，装好后打开应用看看",
                    )
                }
            }
        }
    }

    // A delegated install may outlive this flow; when the device finally runs the recorded
    // version, the recorded run becomes the installed one.
    private suspend fun reconcilePendingInstall(config: RunsAppConfig) {
        val install = stored.installed[config.app] ?: return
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
                                    config.app to install.copy(
                                        installedRunId = pendingRunId,
                                        installedRunNumber = install.pendingRunNumber,
                                        installedVersion = info.versionName,
                                        pendingVersion = "",
                                        pendingRunId = null,
                                        pendingRunNumber = 0,
                                    )
                                ),
                    )
                save(stored)
            }
        }
    }

    private fun installedRunNumber(
        install: RepoInstall?,
        match: DeltaMatch,
    ): Int =
        when {
            install == null -> 0
            install.installedRunNumber > 0 -> install.installedRunNumber
            // Old state only stored the source run id; the delta run name carries it too.
            install.installedRunId == match.sourceRunId -> match.sourceRunNumber
            else -> 0
        }

    private fun matchDeltaRun(
        run: RunInfo,
        app: String,
    ): DeltaMatch? {
        val regex = Regex("^" + Regex.escape(app) + "-(\\d+)-(\\d+)$")
        val groups = regex.matchEntire(run.name)?.groupValues ?: return null
        val sourceRunNumber = groups[1].toIntOrNull() ?: return null
        val sourceRunId = groups[2].toLongOrNull() ?: return null
        return DeltaMatch(run = run, sourceRunNumber = sourceRunNumber, sourceRunId = sourceRunId)
    }

    // Two builds finishing at nearly the same time can create their delta runs out of order;
    // the source run id is the build order, so take the largest matching one.
    private fun latestDeltaMatch(
        runs: List<RunInfo>,
        app: String,
    ): DeltaMatch? = runs.mapNotNull { matchDeltaRun(it, app) }.maxByOrNull { it.sourceRunId }

    private suspend fun successfulDeltaRuns(): List<RunInfo> =
        decode<RunsListDto>(get("$DELTA_REPO", "actions/workflows/$DELTA_WORKFLOW/runs?status=success&per_page=100"))
            .workflow_runs

    private suspend fun firstArtifact(
        runId: Long,
        packageName: String,
    ): ArtInfo? =
        decode<ArtListDto>(get("$DELTA_REPO", "actions/runs/$runId/artifacts?per_page=100"))
            .artifacts
            .firstOrNull { !it.expired && it.name == packageName }

    // 这两个应用在目标设备上永远装着：没有存档记录时按已知包名直接找。
    private suspend fun installedInfo(config: RunsAppConfig) =
        (stored.installed[config.app]?.packageName?.takeIf { it.isNotBlank() } ?: config.packageName)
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
        app: String,
        reducer: (RunsAppState) -> RunsAppState,
    ) {
        _state.update { list -> list.map { if (it.app == app) reducer(it) else it } }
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
            val installed =
                raw.installed.mapKeys { (key, _) ->
                    when (key) {
                        "conch-6/dsh-Go" -> DSH_GO_APP
                        "conch-6/komi-store" -> KOMI_APP
                        else -> key
                    }
                }
            val migrated =
                if (installed.isEmpty() && raw.legacyInstalledRunId != null) {
                    // 单仓库时代的存档：那会儿只记着 dsh-Go。
                    mapOf(
                        DSH_GO_APP to
                            RepoInstall(
                                installedRunId = raw.legacyInstalledRunId,
                                packageName = raw.legacyPackageName,
                                installedVersion = raw.legacyInstalledVersion,
                                pendingVersion = raw.legacyPendingVersion,
                                pendingRunId = raw.legacyPendingRunId,
                            ),
                    )
                } else {
                    installed
                }
            raw.copy(
                legacyInstalledRunId = null,
                legacyPackageName = "",
                legacyInstalledVersion = "",
                legacyPendingVersion = "",
                legacyPendingRunId = null,
                installed = migrated,
            )
        } catch (e: Exception) {
            StoredRunsState()
        }

    private fun formatDate(value: String): String =
        runCatching {
            Instant.parse(value).atZone(ZoneId.systemDefault()).toLocalDate().toString()
        }.getOrDefault("")

    private companion object {
        const val DSH_GO_APP = "dsh-Go"
        const val KOMI_APP = "komi-store"
        val CONFIGS =
            listOf(
                RunsAppConfig(
                    app = DSH_GO_APP,
                    filePrefix = "dsh-go",
                    packageName = "io.github.ccch1mneyyy.dsh_app",
                ),
                RunsAppConfig(
                    app = KOMI_APP,
                    filePrefix = "komi",
                    packageName = "com.komi.teny",
                ),
            )
        const val DELTA_REPO = "conch-6/delta"
        const val DELTA_WORKFLOW = "delta.yml"
        const val GITHUB_API = "https://api.github.com/repos"
        const val STATE_FILE_NAME = ".runs-app-state.json"
    }
}
