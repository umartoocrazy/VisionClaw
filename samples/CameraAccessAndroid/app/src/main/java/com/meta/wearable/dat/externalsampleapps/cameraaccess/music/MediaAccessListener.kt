// Empty notification listener. Its only job is to give the app "Notification
// access", which Android requires before an app may read and control other
// apps' media sessions (MediaSessionManager.getActiveSessions). The play_music
// tool uses that to tell Apple Music to play from a search. No notification is
// read or stored.

package com.meta.wearable.dat.externalsampleapps.cameraaccess.music

import android.service.notification.NotificationListenerService

class MediaAccessListener : NotificationListenerService()
