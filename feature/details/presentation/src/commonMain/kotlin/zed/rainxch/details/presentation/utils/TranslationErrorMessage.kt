package zed.rainxch.details.presentation.utils

import org.jetbrains.compose.resources.getString
import zed.rainxch.details.domain.model.TranslationLanguageNotSupportedException
import zed.rainxch.details.presentation.model.SupportedLanguages
import zed.rainxch.githubstore.core.presentation.res.Res
import zed.rainxch.githubstore.core.presentation.res.translation_failed
import zed.rainxch.githubstore.core.presentation.res.translation_language_not_supported

internal suspend fun translationErrorMessage(throwable: Throwable): String =
    when (throwable) {
        is TranslationLanguageNotSupportedException -> {
            getString(
                Res.string.translation_language_not_supported,
                SupportedLanguages.all
                    .firstOrNull { it.code == throwable.languageCode }
                    ?.displayName
                    ?: throwable.languageCode,
            )
        }

        else -> {
            getString(Res.string.translation_failed)
        }
    }
