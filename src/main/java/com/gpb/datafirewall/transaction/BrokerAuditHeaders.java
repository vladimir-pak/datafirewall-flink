package com.gpb.datafirewall.transaction;

import java.util.Base64;
import java.util.Locale;
import java.util.Map;

/** Converts incoming broker properties to values suitable for Kafka audit JSON. */
public final class BrokerAuditHeaders {
    private BrokerAuditHeaders() {}

    public static void putProperty(Map<String, Object> headers, String name, Object value) {
        if (value == null) return;

        String key = name.toLowerCase(Locale.ROOT);
        if (key.contains("password") || key.contains("authorization") || key.contains("token")
                || key.contains("secret") || key.contains("credential")) {
            headers.put(name, "***");
        } else if (value instanceof byte[] bytes) {
            headers.put(name, Base64.getEncoder().encodeToString(bytes));
        } else if (value instanceof String || value instanceof Number || value instanceof Boolean) {
            headers.put(name, value);
        } else {
            headers.put(name, value.toString());
        }
    }
}
