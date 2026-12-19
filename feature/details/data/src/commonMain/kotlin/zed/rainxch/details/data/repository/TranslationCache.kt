package zed.rainxch.details.data.repository

import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import zed.rainxch.details.domain.model.TranslationResult
import kotlin.time.Clock
import kotlin.time.ExperimentalTime

internal class TranslationCache(
    private val maxSize: Int = MAX_CACHE_SIZE,
    private val ttlMs: Long = CACHE_TTL_MS,
) {
    private val mutex = Mutex()
    private val entries = LinkedHashMap<TranslationCacheKey, CachedTranslation>(maxSize, 0.75f, true)

    suspend fun get(key: TranslationCacheKey): TranslationResult? =
        mutex.withLock {
            val cached = entries[key]
            when {
                cached == null -> {
                    null
                }

                cached.isExpired(ttlMs) -> {
                    entries.remove(key)
                    null
                }

                else -> {
                    cached.result
                }
            }
        }

    suspend fun put(
        key: TranslationCacheKey,
        result: TranslationResult,
    ) {
        mutex.withLock {
            if (entries.size >= maxSize) {
                val firstKey = entries.keys.first()
                entries.remove(firstKey)
            }
            entries[key] = CachedTranslation(result)
        }
    }

    private companion object {
        private const val MAX_CACHE_SIZE = 50
        private const val CACHE_TTL_MS = 30 * 60 * 1000L
    }

    @OptIn(ExperimentalTime::class)
    private class CachedTranslation(
        val result: TranslationResult,
        private val timestamp: Long = Clock.System.now().toEpochMilliseconds(),
    ) {
        fun isExpired(ttlMs: Long): Boolean = Clock.System.now().toEpochMilliseconds() - timestamp > ttlMs
    }
}

internal data class TranslationCacheKey(
    val text: String,
    val targetLanguage: String,
    val sourceLanguage: String,
)
