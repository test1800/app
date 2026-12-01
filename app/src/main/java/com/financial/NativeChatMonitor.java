package com.financial;

import android.content.Context;
import android.os.Handler;
import android.os.Looper;
import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;
import org.json.JSONArray;
import org.json.JSONObject;
import java.net.URI;
import java.net.URLEncoder;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.UUID;

/** Native chat socket owned by the foreground monitor service, not the WebView. */
public final class NativeChatMonitor {
    private static final String WS_URL = "wss://crypto-signal-chat.rxw.workers.dev/ws";
    private static final String PREFS = "native_chat_monitor";
    private static final String KEY_CLIENT = "client_id";
    private static final String KEY_SEEN = "seen_message_ids";
    private static final long RECONNECT_MS = 4000L;
    private static final Handler HANDLER = new Handler(Looper.getMainLooper());
    private static volatile Context appContext;
    private static volatile WebSocketClient socket;
    private static volatile boolean started = false;
    private static final Object LOCK = new Object();
    private static final Runnable RECONNECT = NativeChatMonitor::connect;

    private NativeChatMonitor() {}

    public static void start(Context context) {
        appContext = context.getApplicationContext();
        synchronized (LOCK) {
            if (started) return;
            started = true;
        }
        connect();
    }

    public static void stop() {
        synchronized (LOCK) {
            started = false;
            HANDLER.removeCallbacks(RECONNECT);
            WebSocketClient old = socket;
            socket = null;
            if (old != null) try { old.close(1000, "monitor stopped"); } catch (Exception ignored) {}
        }
    }

    private static String clientId(Context context) {
        android.content.SharedPreferences prefs = context.getSharedPreferences(PREFS, Context.MODE_PRIVATE);
        String id = prefs.getString(KEY_CLIENT, null);
        if (id == null || id.trim().isEmpty()) {
            id = "android-native-" + UUID.randomUUID();
            prefs.edit().putString(KEY_CLIENT, id).apply();
        }
        return id;
    }

    private static void connect() {
        Context context = appContext;
        if (context == null || !started) return;
        try {
            String query = "?name=" + URLEncoder.encode("Android Background", "UTF-8")
                    + "&client=" + URLEncoder.encode(clientId(context), "UTF-8");
            WebSocketClient client = new WebSocketClient(new URI(WS_URL + query)) {
                @Override public void onOpen(ServerHandshake handshake) {}
                @Override public void onMessage(String raw) { handleMessage(context, raw); }
                @Override public void onClose(int code, String reason, boolean remote) { scheduleReconnect(); }
                @Override public void onError(Exception ex) { scheduleReconnect(); }
            };
            synchronized (LOCK) {
                if (!started) return;
                WebSocketClient previous = socket;
                socket = client;
                if (previous != null) try { previous.close(); } catch (Exception ignored) {}
            }
            client.connect();
        } catch (Exception ignored) { scheduleReconnect(); }
    }

    private static void scheduleReconnect() {
        if (!started) return;
        HANDLER.removeCallbacks(RECONNECT);
        HANDLER.postDelayed(RECONNECT, RECONNECT_MS);
    }

    private static void handleMessage(Context context, String raw) {
        try {
            JSONObject event = new JSONObject(raw);
            String type = event.optString("type", "");
            if ("init".equals(type)) {
                JSONArray messages = event.optJSONArray("messages");
                if (messages != null) for (int i = 0; i < messages.length(); i++) {
                    JSONObject item = messages.optJSONObject(i);
                    if (item != null) remember(context, item.optString("id", ""));
                }
                return;
            }
            if (!"message".equals(type)) return;
            JSONObject message = event.optJSONObject("message");
            if (message == null) return;
            String id = message.optString("id", "");
            if (id.isEmpty() || !remember(context, id)) return;
            if (clientId(context).equals(message.optString("clientId", ""))) return;
            if (MainActivity.isActivityResumed() && !MainActivity.isAppLocked(context)) return;
            String body = message.optString("name", "Trader") + ": " + message.optString("text", "New message");
            if (body.length() > 180) body = body.substring(0, 180);
            NotificationHelper.show(context, "CHAT", "Crypto Signal Global Chat", body, false);
        } catch (Exception ignored) {}
    }

    private static boolean remember(Context context, String id) {
        if (id == null || id.isEmpty()) return false;
        synchronized (LOCK) {
            android.content.SharedPreferences prefs = context.getSharedPreferences(PREFS, Context.MODE_PRIVATE);
            Set<String> ids = new LinkedHashSet<>();
            try {
                JSONArray saved = new JSONArray(prefs.getString(KEY_SEEN, "[]"));
                for (int i = 0; i < saved.length(); i++) {
                    String value = saved.optString(i, "");
                    if (!value.isEmpty()) ids.add(value);
                }
            } catch (Exception ignored) {}
            if (ids.contains(id)) return false;
            ids.add(id);
            while (ids.size() > 500) ids.remove(ids.iterator().next());
            JSONArray out = new JSONArray();
            for (String value : ids) out.put(value);
            prefs.edit().putString(KEY_SEEN, out.toString()).apply();
            return true;
        }
    }
}
