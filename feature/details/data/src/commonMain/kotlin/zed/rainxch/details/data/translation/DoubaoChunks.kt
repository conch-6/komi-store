package zed.rainxch.details.data.translation

internal data class DoubaoChunk(
    val text: String,
)

internal data class DoubaoJob(
    val segmentIndex: Int,
    val chunk: DoubaoChunk,
)

internal const val DOUBAO_MAX_REQUEST_CHARS = 8_000
internal const val DOUBAO_MAX_REQUEST_ITEMS = 100

internal fun joinPieces(pieces: List<String>): String {
    val builder = StringBuilder()
    pieces.forEachIndexed { index, piece ->
        builder.append(piece)
        if (index < pieces.lastIndex) builder.append("\n")
    }
    return builder.toString()
}

internal fun splitLongSegment(core: String): List<DoubaoChunk> {
    if (core.length <= DOUBAO_MAX_REQUEST_CHARS) return listOf(DoubaoChunk(text = core))

    val chunks = mutableListOf<DoubaoChunk>()
    val builder = StringBuilder()

    for (line in core.split("\n")) {
        if (line.length > DOUBAO_MAX_REQUEST_CHARS) {
            chunks.add(DoubaoChunk(text = builder.toString()))
            builder.clear()
            var start = 0
            while (start < line.length) {
                val end = minOf(start + DOUBAO_MAX_REQUEST_CHARS, line.length)
                chunks.add(DoubaoChunk(text = line.substring(start, end)))
                start = end
            }
            continue
        }
        if (builder.isNotEmpty() && builder.length + line.length + 1 > DOUBAO_MAX_REQUEST_CHARS) {
            chunks.add(DoubaoChunk(text = builder.toString()))
            builder.clear()
        }
        if (builder.isNotEmpty()) builder.append("\n")
        builder.append(line)
    }
    if (builder.isNotEmpty()) chunks.add(DoubaoChunk(text = builder.toString()))

    return chunks.filter { it.text.isNotBlank() }.ifEmpty { listOf(DoubaoChunk(text = core)) }
}

internal fun batchJobs(jobs: List<DoubaoJob>): List<List<DoubaoJob>> {
    val batches = mutableListOf<List<DoubaoJob>>()
    var current = mutableListOf<DoubaoJob>()
    var currentChars = 0

    for (job in jobs) {
        val length = job.chunk.text.length
        val exceedsChars = currentChars + length > DOUBAO_MAX_REQUEST_CHARS
        val exceedsCount = current.size >= DOUBAO_MAX_REQUEST_ITEMS
        if (current.isNotEmpty() && (exceedsChars || exceedsCount)) {
            batches.add(current)
            current = mutableListOf()
            currentChars = 0
        }
        current.add(job)
        currentChars += length
    }
    if (current.isNotEmpty()) batches.add(current)
    return batches
}
