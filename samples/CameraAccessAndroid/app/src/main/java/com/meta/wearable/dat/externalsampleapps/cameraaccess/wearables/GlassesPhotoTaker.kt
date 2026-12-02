// Single photos from the glasses through the DAT Photo capability, the same kind
// of capture Meta AI uses for "what am I looking at": the glasses take one still
// instead of opening a video stream, so the privacy LED flashes once rather than
// staying on for a stream.

package com.meta.wearable.dat.externalsampleapps.cameraaccess.wearables

import android.util.Log
import com.meta.wearable.dat.camera.Camera
import com.meta.wearable.dat.camera.addCamera
import com.meta.wearable.dat.camera.photo.Photo
import com.meta.wearable.dat.camera.photo.types.PhotoQuality
import com.meta.wearable.dat.camera.photo.types.PhotoResolution
import com.meta.wearable.dat.camera.photo.types.PhotoState
import com.meta.wearable.dat.camera.types.StreamConfiguration
import com.meta.wearable.dat.camera.types.VideoQuality
import com.meta.wearable.dat.core.Wearables
import com.meta.wearable.dat.core.selectors.DeviceSelector
import com.meta.wearable.dat.core.session.DeviceSession
import com.meta.wearable.dat.core.session.DeviceSessionState
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.selects.select
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull

class GlassesPhotoTaker(private val selector: () -> DeviceSelector) {
  private val mutex = Mutex()
  private var session: DeviceSession? = null
  private var camera: Camera? = null
  private var photo: Photo? = null

  /** Takes one photo and returns its JPEG bytes. Throws when the glasses cannot. */
  suspend fun take(): ByteArray = mutex.withLock {
    try {
      capture(ensureOpen())
    } catch (e: Exception) {
      // A failed capture often leaves the session half-dead: close it fully and
      // try once more on a fresh one before giving up.
      Log.w(TAG, "photo failed (${e.message}); retrying on a fresh session")
      releaseAndWait()
      try {
        capture(ensureOpen())
      } catch (e2: Exception) {
        releaseAndWait()
        throw e2
      }
    }
  }

  private suspend fun capture(p: Photo): ByteArray = coroutineScope {
    // Subscribe before asking for the photo so the result cannot slip past.
    val result = async(start = CoroutineStart.UNDISPATCHED) { p.photoStream.first() }
    val error = async(start = CoroutineStart.UNDISPATCHED) { p.errors.first() }
    p.capturePhoto(PhotoResolution.MEDIUM, PhotoQuality.HIGH)
    try {
      withTimeout(CAPTURE_TIMEOUT_MS) {
        select<ByteArray> {
          result.onAwait { it.imageData }
          error.onAwait { throw IllegalStateException("glasses photo failed: $it") }
        }
      }
    } finally {
      result.cancel()
      error.cancel()
    }
  }

  private suspend fun ensureOpen(): Photo {
    photo?.let { if (it.state.value == PhotoState.STARTED) return it }
    releaseAndWait()
    val s = Wearables.createSession(selector()).getOrElse { throw it }
    session = s
    s.start()
    val started = withTimeout(SESSION_TIMEOUT_MS) {
      s.state.first { it == DeviceSessionState.STARTED || it == DeviceSessionState.STOPPED }
    }
    check(started == DeviceSessionState.STARTED) { "glasses session did not start" }
    val cam = s.addCamera(StreamConfiguration(videoQuality = VideoQuality.HIGH, frameRate = 15))
        .getOrElse { throw it }
    camera = cam
    val p = cam.photo
    photo = p
    val state = withTimeout(SESSION_TIMEOUT_MS) {
      p.state.first { it == PhotoState.STARTED || it == PhotoState.STOPPED }
    }
    check(state == PhotoState.STARTED) { "glasses photo did not start ($state)" }
    Log.i(TAG, "glasses photo ready")
    return p
  }

  /** Closes the glasses session; the next take() opens a new one. */
  suspend fun close() = mutex.withLock { releaseAndWait() }

  /** Release, then wait for the glasses to drop the old session: opening a new
   *  one while the old is still closing fails or hangs ("session already exists"). */
  private suspend fun releaseAndWait() {
    val old = session
    release()
    if (old != null) {
      withTimeoutOrNull(5_000) { old.state.first { it == DeviceSessionState.STOPPED } }
    }
  }

  private fun release() {
    runCatching { photo?.stop() }
    runCatching { camera?.stop() }
    runCatching { camera?.close() }
    runCatching { session?.stop() }
    photo = null
    camera = null
    session = null
  }

  private companion object {
    const val TAG = "GlassesPhotoTaker"
    const val SESSION_TIMEOUT_MS = 15_000L
    const val CAPTURE_TIMEOUT_MS = 20_000L
  }
}
