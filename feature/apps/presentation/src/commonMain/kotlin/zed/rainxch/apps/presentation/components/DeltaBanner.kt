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
import androidx.compose.material3.LocalContentColor
import androidx.compose.runtime.Composable
import androidx.compose.runtime.CompositionLocalProvider
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.unit.dp
import org.jetbrains.compose.resources.stringResource
import zed.rainxch.core.domain.repository.DeltaState
import zed.rainxch.core.domain.repository.DeltaStatus
import zed.rainxch.core.presentation.components.buttons.KomiButton
import zed.rainxch.core.presentation.components.buttons.KomiButtonSize
import zed.rainxch.core.presentation.components.buttons.KomiButtonVariant
import zed.rainxch.core.presentation.components.text.KomiText
import zed.rainxch.core.presentation.components.text.KomiTextRole
import zed.rainxch.core.presentation.locals.LocalPersonality
import zed.rainxch.githubstore.core.presentation.res.Res
import zed.rainxch.githubstore.core.presentation.res.delta_banner_failed
import zed.rainxch.githubstore.core.presentation.res.delta_banner_idle
import zed.rainxch.githubstore.core.presentation.res.delta_banner_no_token
import zed.rainxch.githubstore.core.presentation.res.delta_banner_ready
import zed.rainxch.githubstore.core.presentation.res.delta_banner_running
import zed.rainxch.githubstore.core.presentation.res.delta_button_refresh
import zed.rainxch.githubstore.core.presentation.res.delta_button_start

// Status of the delta workflow plus the button that hands the updatable apps to it.
@Composable
fun DeltaBanner(
    state: DeltaState,
    onStart: () -> Unit,
    onRefresh: () -> Unit,
    modifier: Modifier = Modifier,
) {
    val colors = LocalPersonality.current.colors
    val shape = LocalPersonality.current.shape
    val statusText =
        when {
            !state.hasToken -> stringResource(Res.string.delta_banner_no_token)
            state.status == DeltaStatus.RUNNING -> stringResource(Res.string.delta_banner_running)
            state.status == DeltaStatus.READY -> stringResource(Res.string.delta_banner_ready, state.readyCount)
            state.status == DeltaStatus.FAILED -> stringResource(Res.string.delta_banner_failed)
            else -> stringResource(Res.string.delta_banner_idle)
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
                KomiText(
                    text = statusText,
                    role = KomiTextRole.Body,
                    color = colors.onPrimaryContainer,
                )

                Spacer(Modifier.height(10.dp))

                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.spacedBy(10.dp),
                ) {
                    KomiButton(
                        onClick = onStart,
                        label = stringResource(Res.string.delta_button_start),
                        variant = KomiButtonVariant.Primary,
                        size = KomiButtonSize.Sm,
                        enabled = !state.isSubmitting,
                        modifier = Modifier.weight(1f),
                    )

                    KomiButton(
                        onClick = onRefresh,
                        label = stringResource(Res.string.delta_button_refresh),
                        variant = KomiButtonVariant.Outline,
                        size = KomiButtonSize.Sm,
                        enabled = !state.isBusy,
                        modifier = Modifier.weight(1f),
                    )
                }
            }
        }
    }
}
