package zed.rainxch.apps.presentation.components

import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.LocalContentColor
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.CompositionLocalProvider
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.unit.dp
import org.jetbrains.compose.resources.stringResource
import zed.rainxch.core.domain.repository.RunsAppPhase
import zed.rainxch.core.domain.repository.RunsAppState
import zed.rainxch.core.presentation.components.buttons.KomiButton
import zed.rainxch.core.presentation.components.buttons.KomiButtonSize
import zed.rainxch.core.presentation.components.buttons.KomiButtonVariant
import zed.rainxch.core.presentation.components.text.KomiText
import zed.rainxch.core.presentation.components.text.KomiTextRole
import zed.rainxch.core.presentation.locals.LocalPersonality
import zed.rainxch.githubstore.core.presentation.res.Res
import zed.rainxch.githubstore.core.presentation.res.runs_app_install
import zed.rainxch.githubstore.core.presentation.res.runs_app_installed_version
import zed.rainxch.githubstore.core.presentation.res.runs_app_latest
import zed.rainxch.githubstore.core.presentation.res.runs_app_no_runs
import zed.rainxch.githubstore.core.presentation.res.runs_app_not_installed
import zed.rainxch.githubstore.core.presentation.res.runs_app_phase_checking
import zed.rainxch.githubstore.core.presentation.res.runs_app_phase_delta
import zed.rainxch.githubstore.core.presentation.res.runs_app_phase_downloading
import zed.rainxch.githubstore.core.presentation.res.runs_app_phase_installing
import zed.rainxch.githubstore.core.presentation.res.runs_app_token
import zed.rainxch.githubstore.core.presentation.res.runs_app_token_cancel
import zed.rainxch.githubstore.core.presentation.res.runs_app_token_hint
import zed.rainxch.githubstore.core.presentation.res.runs_app_token_save
import zed.rainxch.githubstore.core.presentation.res.runs_app_token_title
import zed.rainxch.githubstore.core.presentation.res.runs_app_update
import zed.rainxch.githubstore.core.presentation.res.runs_app_up_to_date

// The one app that ships as Actions artifacts, kept apart from the library.
@Composable
fun RunsAppCard(
    state: RunsAppState,
    onUpdate: () -> Unit,
    onSetToken: (String) -> Unit,
    modifier: Modifier = Modifier,
) {
    val colors = LocalPersonality.current.colors
    val shape = LocalPersonality.current.shape
    var showTokenDialog by remember { mutableStateOf(false) }

    if (showTokenDialog) {
        TokenDialog(
            onSave = { token ->
                showTokenDialog = false
                if (token.isNotBlank()) onSetToken(token.trim())
            },
            onDismiss = { showTokenDialog = false },
        )
    }

    Box(
        modifier = modifier
            .fillMaxWidth()
            .clip(RoundedCornerShape(shape.corner))
            .background(colors.primaryContainer)
            .border(
                width = 0.5.dp,
                color = colors.divider,
                shape = RoundedCornerShape(shape.corner),
            ),
    ) {
        CompositionLocalProvider(LocalContentColor provides colors.onPrimaryContainer) {
            Column(modifier = Modifier.padding(horizontal = 16.dp, vertical = 12.dp)) {
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.spacedBy(10.dp),
                    verticalAlignment = Alignment.CenterVertically,
                ) {
                    KomiText(
                        text = state.repo.substringAfter('/'),
                        role = KomiTextRole.CardTitle,
                        color = colors.onPrimaryContainer,
                        modifier = Modifier.weight(1f),
                    )
                    KomiButton(
                        onClick = { showTokenDialog = true },
                        label = stringResource(Res.string.runs_app_token),
                        variant = KomiButtonVariant.Outline,
                        size = KomiButtonSize.Sm,
                    )
                }

                Spacer(Modifier.height(8.dp))

                val latestLine =
                    if (state.latestRunId == null) {
                        stringResource(Res.string.runs_app_no_runs)
                    } else {
                        stringResource(
                            Res.string.runs_app_latest,
                            state.latestRunNumber,
                            state.latestDate,
                            formatSize(state.artifactSizeBytes),
                        )
                    }
                KomiText(
                    text = latestLine,
                    role = KomiTextRole.Body,
                    color = colors.onPrimaryContainer,
                )

                // 构建号 0 表示已装的那个构建已不在最近的 runs 列表里。
                val installedLine =
                    if (state.installedVersion.isBlank()) {
                        stringResource(Res.string.runs_app_not_installed)
                    } else {
                        stringResource(
                            Res.string.runs_app_installed_version,
                            state.installedVersion,
                            state.installedRunNumber,
                        )
                    }
                KomiText(
                    text = installedLine,
                    role = KomiTextRole.Body,
                    color = colors.onPrimaryContainer,
                )

                val statusLine =
                    when (state.phase) {
                        RunsAppPhase.CHECKING -> stringResource(Res.string.runs_app_phase_checking)
                        RunsAppPhase.DELTA_WAITING -> stringResource(Res.string.runs_app_phase_delta)
                        RunsAppPhase.DOWNLOADING ->
                            stringResource(Res.string.runs_app_phase_downloading, state.progressPercent ?: 0)
                        RunsAppPhase.INSTALLING -> stringResource(Res.string.runs_app_phase_installing)
                        RunsAppPhase.FAILED ->
                            if (state.message.isBlank()) "" else "失败：${state.message}"
                        RunsAppPhase.IDLE -> state.message
                    }
                if (statusLine.isNotBlank()) {
                    Spacer(Modifier.height(6.dp))
                    KomiText(
                        text = statusLine,
                        role = KomiTextRole.Body,
                        color =
                            if (state.phase == RunsAppPhase.FAILED) {
                                colors.error
                            } else {
                                colors.onPrimaryContainer
                            },
                    )
                }

                Spacer(Modifier.height(10.dp))

                // 已是最新 = 记录的已装构建就是最新成功的构建。构建号 0（已装构建太老、不在
                // 最近列表里）时按钮保留，那种边缘情况重装一次是更实在的选择。
                val upToDate =
                    state.latestRunId != null &&
                        state.installedVersion.isNotBlank() &&
                        state.installedRunNumber == state.latestRunNumber
                val buttonLabel =
                    when {
                        state.latestRunId == null -> null
                        state.installedVersion.isBlank() -> stringResource(Res.string.runs_app_install)
                        upToDate -> stringResource(Res.string.runs_app_up_to_date)
                        else -> stringResource(Res.string.runs_app_update)
                    }
                if (buttonLabel != null) {
                    KomiButton(
                        onClick = onUpdate,
                        label = buttonLabel,
                        variant = KomiButtonVariant.Primary,
                        size = KomiButtonSize.Sm,
                        enabled = !upToDate && !state.busy && state.latestRunId != null,
                        loading = state.busy,
                        fullWidth = true,
                    )
                }
            }
        }
    }
}

private fun formatSize(bytes: Long): String {
    if (bytes <= 0L) return ""
    return "${bytes / (1024L * 1024L)}MB"
}

@Composable
private fun TokenDialog(
    onSave: (String) -> Unit,
    onDismiss: () -> Unit,
) {
    var text by remember { mutableStateOf("") }
    AlertDialog(
        onDismissRequest = onDismiss,
        title = { Text(stringResource(Res.string.runs_app_token_title)) },
        text = {
            Column {
                Text(stringResource(Res.string.runs_app_token_hint))
                Spacer(Modifier.height(8.dp))
                OutlinedTextField(
                    value = text,
                    onValueChange = { text = it },
                    singleLine = true,
                    modifier = Modifier.fillMaxWidth(),
                )
            }
        },
        confirmButton = {
            TextButton(onClick = { onSave(text) }) {
                Text(stringResource(Res.string.runs_app_token_save))
            }
        },
        dismissButton = {
            TextButton(onClick = onDismiss) {
                Text(stringResource(Res.string.runs_app_token_cancel))
            }
        },
    )
}
