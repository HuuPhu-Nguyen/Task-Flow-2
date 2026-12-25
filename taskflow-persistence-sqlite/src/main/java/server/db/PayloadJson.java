package server.db;

import com.google.gson.Gson;

/** Reads and writes the JSON columns for task payloads and results. */
final class PayloadJson {
    private static final Gson GSON = new Gson();

    private PayloadJson() {
    }

    /** A missing payload becomes SQL {@code NULL}. */
    static String toJson(Object payload) {
        return payload == null ? null : GSON.toJson(payload);
    }

    /**
     * A missing result becomes the JSON text {@code null}, because SQL
     * {@code NULL} means that the task has no committed result.
     */
    static String toTaskResultJson(Object payload) {
        return GSON.toJson(payload);
    }

    static Object fromJson(String json) {
        if (json == null || json.isBlank()) {
            return null;
        }
        return GSON.fromJson(json, Object.class);
    }
}
