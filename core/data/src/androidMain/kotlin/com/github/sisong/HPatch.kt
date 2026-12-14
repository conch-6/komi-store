package com.github.sisong

// Thin JNI binding to the prebuilt libhpatchz.so (HDiffPatch, v5.1.3, sdk_android_hpatchz).
// The native side exports the symbol for exactly this one method, which is not overloaded.
object HPatch {
    init {
        System.loadLibrary("hpatchz")
    }

    // Returns 0 when the patched file was written; anything else is an error code.
    external fun patch(
        oldFileName: String,
        diffFileName: String,
        outNewFileName: String,
        cacheMemory: Long = 4L * 1024L * 1024L,
        threadNum: Int = 1,
        isChecksumNewData: Boolean = true,
    ): Int
}
