package zed.rainxch.details.data.translation

internal data class TextSegment(
    val text: String,
    val translatable: Boolean,
)

private val fencedCodeRegex = Regex("```[\\s\\S]*?```")
private val inlineCodeRegex = Regex("`[^`\\n]+`")
private val htmlTagRegex = Regex("</?[A-Za-z][^>\\n]*>")
private val linkRegex = Regex("(!?)\\[([^\\]\\n]*)\\]\\(([^)\\n]*)\\)")
private val bareUrlRegex = Regex("https?://[^\\s<>\"')]+")
private val emphasisRegex = Regex("(\\*\\*|__|\\*|_)([^\\s*_][^*\\n_]*?)\\1")
private val headingRegex = Regex("(?m)^(#{1,6})([ \\t]*)")
private val listMarkerRegex = Regex("(?m)^([ \\t]*)(>|[-*+]|\\d+\\.)([ \\t]+)")
private val tablePipeRegex = Regex("\\|")
private val wordRegex = Regex("[A-Za-z0-9\\u00c0-\\uffff]")

private const val LINK_URL_GROUP = 3
private const val LINK_MARKER_LENGTH = 3

internal fun splitProtectedSegments(text: String): List<TextSegment> {
    if (text.isEmpty()) return emptyList()
    val spans = mutableListOf<IntRange>()

    fun isFree(
        start: Int,
        end: Int,
    ): Boolean = spans.none { start < it.last + 1 && it.first < end }

    fun add(
        start: Int,
        end: Int,
    ) {
        if (end > start && isFree(start, end)) spans.add(start until end)
    }

    collectCodeSpans(text, ::add)
    collectLinkSpans(text, ::add, ::isFree)
    collectMarkerSpans(text, ::add, ::isFree)

    return buildSegments(text, mergeSpans(spans))
}

private fun collectCodeSpans(
    text: String,
    add: (Int, Int) -> Unit,
) {
    for (match in fencedCodeRegex.findAll(text)) add(match.range.first, match.range.last + 1)
    for (match in inlineCodeRegex.findAll(text)) add(match.range.first, match.range.last + 1)
    for (match in htmlTagRegex.findAll(text)) add(match.range.first, match.range.last + 1)
}

private fun collectLinkSpans(
    text: String,
    add: (Int, Int) -> Unit,
    isFree: (Int, Int) -> Boolean,
) {
    for (match in linkRegex.findAll(text)) {
        val start = match.range.first
        val end = match.range.last + 1
        if (!isFree(start, end)) continue
        val url = match.groupValues[LINK_URL_GROUP]
        val close = end - url.length - LINK_MARKER_LENGTH
        add(start, start + match.groupValues[1].length + 1)
        add(close, close + 1)
        add(close + 1, end)
    }

    for (match in bareUrlRegex.findAll(text)) add(match.range.first, match.range.last + 1)
}

private fun collectMarkerSpans(
    text: String,
    add: (Int, Int) -> Unit,
    isFree: (Int, Int) -> Boolean,
) {
    for (match in emphasisRegex.findAll(text)) {
        val start = match.range.first
        val end = match.range.last + 1
        if (!isFree(start, end)) continue
        val marker = match.groupValues[1]
        add(start, start + marker.length)
        add(end - marker.length, end)
    }

    for (match in headingRegex.findAll(text)) {
        if (!isFree(match.range.first, match.range.last + 1)) continue
        add(match.range.first, match.range.last + 1)
    }

    for (match in listMarkerRegex.findAll(text)) {
        val start = match.range.first
        if (!isFree(start, match.range.last + 1)) continue
        val indent = match.groupValues[1].length
        val marker = match.groupValues[2].length
        add(start + indent, start + indent + marker)
    }

    for (match in tablePipeRegex.findAll(text)) add(match.range.first, match.range.last + 1)
}

private fun mergeSpans(spans: List<IntRange>): List<IntRange> {
    val merged = mutableListOf<IntRange>()
    for (span in spans.sortedBy { it.first }) {
        val last = merged.lastOrNull()
        if (last != null && span.first <= last.last + 1) {
            merged[merged.lastIndex] = last.first..maxOf(last.last, span.last)
        } else {
            merged.add(span)
        }
    }
    return merged
}

private fun buildSegments(
    text: String,
    spans: List<IntRange>,
): List<TextSegment> {
    val segments = mutableListOf<TextSegment>()
    var cursor = 0
    for (span in spans) {
        if (span.first > cursor) {
            segments.add(TextSegment(text.substring(cursor, span.first), translatable = true))
        }
        segments.add(TextSegment(text.substring(span.first, span.last + 1), translatable = false))
        cursor = span.last + 1
    }
    if (cursor < text.length) {
        segments.add(TextSegment(text.substring(cursor), translatable = true))
    }
    return segments
}

internal fun hasTranslatableWords(text: String): Boolean = wordRegex.containsMatchIn(text)
