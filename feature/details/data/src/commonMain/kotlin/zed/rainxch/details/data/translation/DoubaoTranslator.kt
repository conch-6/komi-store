package zed.rainxch.details.data.translation

import io.ktor.client.HttpClient
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.contentType
import io.ktor.http.isSuccess
import kotlinx.serialization.SerializationException
import kotlinx.serialization.builtins.serializer
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import zed.rainxch.core.domain.model.settings.DoubaoLanguageIds
import zed.rainxch.details.domain.model.TranslationLanguageNotSupportedException
import zed.rainxch.details.domain.model.TranslationResult

internal class DoubaoTranslator(
    private val httpClient: () -> HttpClient,
    private val json: Json,
) : Translator {
    override val maxChunkSize: Int = DOUBAO_MAX_REQUEST_CHARS

    override val keepsProtectedSpans: Boolean = true

    override suspend fun translate(
        text: String,
        targetLanguage: String,
        sourceLanguage: String,
    ): TranslationResult {
        val target =
            DoubaoLanguageIds.idFor(targetLanguage)
                ?: throw TranslationLanguageNotSupportedException(targetLanguage)
        val source = sourceLanguageId(sourceLanguage)

        val segments = splitProtectedSegments(text)
        val jobs = buildJobs(segments)
        if (jobs.isEmpty()) {
            return TranslationResult(translatedText = text, detectedSourceLanguage = null)
        }

        val translations = mutableMapOf<Int, MutableList<String>>()
        var detected: String? = null

        for (batch in batchJobs(jobs)) {
            val items = request(batch.map { it.chunk.text }, source, target)
            batch.forEachIndexed { index, job ->
                val item = items.getOrNull(index) ?: return@forEachIndexed
                val list = translations.getOrPut(job.segmentIndex) { mutableListOf() }
                list.add(item.translation)
                if (detected == null) detected = item.detectedSourceLanguage
            }
        }

        return TranslationResult(
            translatedText = rebuild(segments, translations),
            detectedSourceLanguage = detected,
        )
    }

    private fun sourceLanguageId(sourceLanguage: String): Int =
        if (sourceLanguage.isBlank() || sourceLanguage.equals("auto", ignoreCase = true)) {
            DoubaoLanguageIds.AUTO
        } else {
            DoubaoLanguageIds.idFor(sourceLanguage) ?: DoubaoLanguageIds.AUTO
        }

    private fun buildJobs(segments: List<TextSegment>): List<DoubaoJob> {
        val jobs = mutableListOf<DoubaoJob>()
        segments.forEachIndexed { index, segment ->
            if (!segment.translatable) return@forEachIndexed
            val core = segment.text.trim()
            if (core.isEmpty() || !hasTranslatableWords(core)) return@forEachIndexed
            for (chunk in splitLongSegment(core)) {
                jobs.add(DoubaoJob(segmentIndex = index, chunk = chunk))
            }
        }
        return jobs
    }

    private fun rebuild(
        segments: List<TextSegment>,
        translations: Map<Int, List<String>>,
    ): String {
        val builder = StringBuilder()
        segments.forEachIndexed { index, segment ->
            if (!segment.translatable) {
                builder.append(segment.text)
                return@forEachIndexed
            }
            val pieces = translations[index]
            if (pieces == null) {
                builder.append(segment.text)
                return@forEachIndexed
            }
            builder.append(segment.text.takeWhile { it.isWhitespace() })
            builder.append(joinPieces(pieces))
            builder.append(segment.text.takeLastWhile { it.isWhitespace() })
        }
        return builder.toString()
    }

    private suspend fun request(
        texts: List<String>,
        source: Int,
        target: Int,
    ): List<DoubaoItem> {
        val response =
            httpClient().post(ENDPOINT) {
                contentType(ContentType.Application.Json)
                setBody(buildPayload(texts, source, target))
            }

        val body = response.bodyAsText()
        if (!response.status.isSuccess()) {
            throw TranslationServiceException("Doubao answered HTTP ${response.status.value}")
        }

        return parseItems(body)
    }

    private fun buildPayload(
        texts: List<String>,
        source: Int,
        target: Int,
    ): String =
        buildString {
            append("{\"source_language\":")
            append(source)
            append(",\"target_language\":")
            append(target)
            append(",\"text_list\":[")
            texts.forEachIndexed { index, text ->
                if (index > 0) append(',')
                append(json.encodeToString(String.serializer(), text))
            }
            append("]}")
        }

    private fun parseItems(body: String): List<DoubaoItem> {
        val root = parseRoot(body)
        checkErrorCode(root)
        return translationList(root).map { element ->
            val item = element.jsonObject
            val detectedId = item["detected_source_language"]?.jsonPrimitive?.intOrNull ?: DoubaoLanguageIds.AUTO
            DoubaoItem(
                translation = item["translation"]?.jsonPrimitive?.content.orEmpty(),
                detectedSourceLanguage =
                    if (detectedId == DoubaoLanguageIds.AUTO) {
                        null
                    } else {
                        DoubaoLanguageIds.codeFor(detectedId)
                    },
            )
        }
    }

    private fun parseRoot(body: String): JsonObject {
        try {
            return json.parseToJsonElement(body).jsonObject
        } catch (e: SerializationException) {
            throw TranslationServiceException("Doubao answered a malformed body", e)
        }
    }

    private fun checkErrorCode(root: JsonObject) {
        val code = root["code"]?.jsonPrimitive?.intOrNull ?: -1
        if (code == 0) return
        val message = root["msg"]?.jsonPrimitive?.content.orEmpty()
        throw TranslationServiceException("Doubao answered with error code $code $message".trim())
    }

    private fun translationList(root: JsonObject): JsonArray {
        val list = root["data"]?.jsonObject?.get("translation_list")?.jsonArray
        if (list == null) {
            throw TranslationServiceException("Doubao answered without a translation list")
        }
        return list
    }

    private data class DoubaoItem(
        val translation: String,
        val detectedSourceLanguage: String?,
    )

    private companion object {
        const val ENDPOINT = "https://ime.doubao.com/api/v1/translate"
    }
}
