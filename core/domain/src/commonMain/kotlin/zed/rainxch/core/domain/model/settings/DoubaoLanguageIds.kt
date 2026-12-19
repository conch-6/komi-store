package zed.rainxch.core.domain.model.settings

object DoubaoLanguageIds {
    const val AUTO: Int = 0

    private val idsByCode: Map<String, Int> =
        mapOf(
            "ar" to 8,
            "bn" to 19,
            "cs" to 28,
            "da" to 32,
            "de" to 33,
            "el" to 37,
            "en" to 38,
            "es" to 40,
            "fi" to 45,
            "fr" to 48,
            "he" to 57,
            "hi" to 58,
            "hu" to 62,
            "id" to 66,
            "it" to 73,
            "ja" to 75,
            "ko" to 85,
            "ms" to 109,
            "nl" to 117,
            "no" to 119,
            "pl" to 130,
            "pt" to 132,
            "pt-br" to 132,
            "ro" to 136,
            "ru" to 137,
            "sv" to 156,
            "th" to 161,
            "tr" to 167,
            "uk" to 173,
            "vi" to 177,
            "zh" to 185,
            "zh-cn" to 185,
            "zh-hans" to 185,
            "zh-hant" to 1002,
            "zh-tw" to 1002,
        )

    private val codesById: Map<Int, String> =
        mapOf(
            8 to "ar",
            19 to "bn",
            28 to "cs",
            32 to "da",
            33 to "de",
            37 to "el",
            38 to "en",
            40 to "es",
            45 to "fi",
            48 to "fr",
            57 to "he",
            58 to "hi",
            62 to "hu",
            66 to "id",
            73 to "it",
            75 to "ja",
            85 to "ko",
            109 to "ms",
            117 to "nl",
            119 to "no",
            130 to "pl",
            132 to "pt",
            136 to "ro",
            137 to "ru",
            156 to "sv",
            161 to "th",
            167 to "tr",
            173 to "uk",
            177 to "vi",
            185 to "zh-CN",
            1002 to "zh-TW",
        )

    fun idFor(code: String): Int? = idsByCode[code.trim().lowercase()]

    fun codeFor(id: Int): String? = codesById[id]

    fun supports(code: String): Boolean = idFor(code) != null
}
