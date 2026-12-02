// Compatibility layer: DAT SDK 0.4.0 had a one-call `Wearables.startStreamSession`.
// From 1.x a stream is DeviceSession -> addCamera -> Camera.stream. This class
// keeps the old shape (state / videoStream / capturePhoto / close) so the view
// models stay unchanged. 0.4.0 is no longer published anywhere.

package com.meta.wearable.dat.externalsampleapps.cameraaccess.wearables

import android.util.Log
import com.meta.wearable.dat.camera.Camera
import com.meta.wearable.dat.camera.Stream
import com.meta.wearable.dat.camera.addCamera
import com.meta.wearable.dat.camera.types.CaptureError
import com.meta.wearable.dat.camera.types.PhotoData
import com.meta.wearable.dat.camera.types.StreamConfiguration
import com.meta.wearable.dat.camera.types.StreamState
import com.meta.wearable.dat.camera.types.VideoFrame
import com.meta.wearable.dat.core.Wearables
import com.meta.wearable.dat.core.selectors.DeviceSelector
import com.meta.wearable.dat.core.session.DeviceSession
import com.meta.wearable.dat.core.session.DeviceSessionState
import com.meta.wearable.dat.core.types.DatResult
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.filterNotNull
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flatMapLatest
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout

/** Old name for the stream state enum; the values used here are unchanged. */
typealias StreamSessionState = StreamState

fun Wearables.startGlassesStreamSession(
    selector: DeviceSelector,
    config: StreamConfiguration,
): GlassesStreamSession = GlassesStreamSession(selector, config)

class GlassesStreamSession internal constructor(
    selector: DeviceSelector,
    config: StreamConfiguration,
) {
  private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
  private val streamFlow = MutableStateFlow<Stream?>(null)
  private val _state = MutableStateFlow(StreamState.STARTING)
  private var session: DeviceSession? = null
  private var camera: Camera? = null

  val state: StateFlow<StreamState> = _state.asStateFlow()

  @OptIn(ExperimentalCoroutinesApi::class)
  val videoStream: Flow<VideoFrame> = streamFlow.filterNotNull().flatMapLatest { it.videoStream }

  init {
    scope.launch { open(selector, config) }
  }

  private suspend fun open(selector: DeviceSelector, config: StreamConfiguration) {
    try {
      val s = Wearables.createSession(selector).getOrElse { throw it }
      session = s
      s.start()
      val started = withTimeout(SESSION_TIMEOUT_MS) {
        s.state.first { it == DeviceSessionState.STARTED || it == DeviceSessionState.STOPPED }
      }
      check(started == DeviceSessionState.STARTED) { "glasses session did not start" }
      scope.launch {
        s.state.collect { if (it == DeviceSessionState.STOPPED) _state.value = StreamState.STOPPED }
      }
      val cam = s.addCamera(config).getOrElse { throw it }
      camera = cam
      val stream = cam.stream
      streamFlow.value = stream
      scope.launch { stream.state.collect { _state.value = it } }
      stream.start().getOrThrow()
    } catch (e: CancellationException) {
      throw e
    } catch (e: Exception) {
      Log.e(TAG, "glasses stream failed to start", e)
      release()
      _state.value = StreamState.STOPPED
    }
  }

  suspend fun capturePhoto(): DatResult<PhotoData, CaptureError>? = streamFlow.value?.capturePhoto()

  fun close() {
    scope.cancel()
    release()
  }

  private fun release() {
    runCatching { camera?.stop() }
    runCatching { camera?.close() }
    runCatching { session?.stop() }
    camera = null
    session = null
    streamFlow.value = null
  }

  private companion object {
    const val TAG = "GlassesStreamSession"
    const val SESSION_TIMEOUT_MS = 15_000L
  }
}
