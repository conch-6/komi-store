package zed.rainxch.details.data.translation

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class TextSegmentsTest {
    @Test
    fun a_fenced_code_block_is_not_translatable() {
        val segments = splitProtectedSegments("Before\n\n```kotlin\nval x = 1\n```\n\nAfter")

        val code = segments.first { it.text.startsWith("```") }
        assertFalse(code.translatable)
        assertEquals("```kotlin\nval x = 1\n```", code.text)
    }

    @Test
    fun inline_code_is_not_translatable() {
        val segments = splitProtectedSegments("Run `npm i widget` now")

        val code = segments.first { it.text.contains("npm i widget") }
        assertFalse(code.translatable)
    }

    @Test
    fun a_link_keeps_its_brackets_and_url_but_translates_the_label() {
        val segments = splitProtectedSegments("See [the docs](https://example.com/docs) now")

        val protectedText = segments.filterNot { it.translatable }.joinToString("") { it.text }
        assertTrue(protectedText.contains("["))
        assertTrue(protectedText.contains("](https://example.com/docs)"))
        assertTrue(segments.any { it.translatable && it.text.contains("the docs") })
    }

    @Test
    fun a_bare_url_is_not_translatable() {
        val segments = splitProtectedSegments("Read https://example.com/flags for details")

        val url = segments.first { it.text.contains("example.com") }
        assertFalse(url.translatable)
    }

    @Test
    fun an_html_tag_is_not_translatable() {
        val segments = splitProtectedSegments("The <b>strict</b> flag matters")

        val tag = segments.first { it.text == "<b>" }
        assertFalse(tag.translatable)
    }

    @Test
    fun emphasis_markers_are_not_translatable() {
        val segments = splitProtectedSegments("Import **Widget** now")

        assertTrue(segments.any { !it.translatable && it.text == "**" })
    }

    @Test
    fun a_list_marker_keeps_its_symbol_and_indentation_stays_translatable() {
        val segments = splitProtectedSegments("- Item one\n  - nested item")

        val dash = segments.first { it.text == "-" }
        assertFalse(dash.translatable)
        assertTrue(segments.any { it.translatable && it.text.contains("Item one") })
    }

    @Test
    fun table_pipes_are_not_translatable() {
        val segments = splitProtectedSegments("| Option | Default |\n| --- | --- |\n| host | localhost |")

        val pipes = segments.filterNot { it.translatable }.filter { it.text == "|" }
        assertEquals(9, pipes.size)
    }

    @Test
    fun a_heading_marker_is_not_translatable() {
        val segments = splitProtectedSegments("## Install")

        val heading = segments.first { !it.translatable }
        assertEquals("## ", heading.text)
    }

    @Test
    fun segments_keep_the_original_text_when_joined_back() {
        val text =
            """
            # Title

            Run `npm i widget` and see [the docs](https://example.com).

            - one
            - two
            """.trimIndent()

        assertEquals(text, splitProtectedSegments(text).joinToString("") { it.text })
    }

    @Test
    fun punctuation_only_segments_have_no_translatable_words() {
        assertFalse(hasTranslatableWords("---"))
        assertFalse(hasTranslatableWords("|"))
        assertTrue(hasTranslatableWords("host"))
    }
}
