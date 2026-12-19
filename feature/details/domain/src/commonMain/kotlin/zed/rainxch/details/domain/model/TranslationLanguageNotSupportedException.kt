package zed.rainxch.details.domain.model

class TranslationLanguageNotSupportedException(
    val languageCode: String,
) : RuntimeException("Translation into '$languageCode' is not supported")
