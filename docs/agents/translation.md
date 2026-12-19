# Translation providers

The `TranslationProvider` enum has `GOOGLE`, `DOUBAO`, `YOUDAO`, `LIBRE_TRANSLATE`, `DEEPL` and `MICROSOFT`. Each provider's settings are stored through `TweaksRepository` (KSafe-encrypted), and `TranslationRepositoryImpl.resolveTranslator()` picks the implementation.

- **LibreTranslate** uses the bundled `translate.disroot.org` mirror when the user's URL setting is blank.
- **DeepL** sends keys ending in `:fx` to `api-free.deepl.com`.
- **Microsoft** uses No-Trace by default: text is never stored and never used for training.
- **Doubao** calls `ime.doubao.com/api/v1/translate` without a key or an account. It has no credential field, so the provider switches immediately in Tweaks.

## Doubao

- The API takes numeric language ids: `source_language` and `target_language`, with `0` meaning "detect". `DoubaoLanguageIds` maps the app's language codes to those ids; `codeFor` maps a detected id back to an app code, so the source language shown in the UI matches `SupportedLanguages`.
- The service supports no Uzbek, so picking `uz` fails with `TranslationLanguageNotSupportedException` (a domain model, so the presentation layer can name the language) and the UI shows the "this service does not support %1$s" message.
- `DoubaoTranslator` sets `keepsProtectedSpans`, so `TranslationRepositoryImpl` sends the whole text in one call and lets the translator own the Markdown structure.
- Markdown is split into translatable and protected segments (`splitProtectedSegments`): code blocks, inline code, HTML tags, link brackets and URLs, emphasis markers, heading markers, list markers and table pipes stay verbatim, only the words between them are sent.
- A request carries at most 100 items and 8000 characters in total; longer text is split into chunks and sent as several requests.
