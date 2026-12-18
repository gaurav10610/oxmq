package io.oxmq.serializer;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.msgpack.jackson.dataformat.MessagePackFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * MessagePack serializer compatible with BullMQ Redis Lua cmsgpack.unpack.
 */
public class BullMsgPack {

    private static final ObjectMapper msgPackMapper = new ObjectMapper(new MessagePackFactory());

    public static final byte[] EMPTY_MAP_BYTES = new byte[]{(byte) 0x80};

    private static final Map<String, String> OPTS_ENCODE_MAP = Map.of(
        "failParentOnFailure", "fpof",
        "continueParentOnFailure", "cpof",
        "ignoreDependencyOnFailure", "idof",
        "removeDependencyOnFailure", "rdof",
        "keepLogs", "kl",
        "deduplication", "de"
    );

    public static byte[] pack(Object object) {
        if (object == null) {
            return new byte[]{(byte) 0xc0};
        }
        if (object instanceof Map<?, ?> m && m.isEmpty()) {
            return EMPTY_MAP_BYTES;
        }
        try {
            return msgPackMapper.writeValueAsBytes(object);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to serialize to MessagePack", e);
        }
    }

    @SuppressWarnings("unchecked")
    public static <T> T unpack(byte[] bytes, Class<T> clazz) {
        try {
            return msgPackMapper.readValue(bytes, clazz);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to deserialize MessagePack", e);
        }
    }

    /**
     * Builds BullMQ ARGV[1] msgpacked arguments array:
     * [1] key prefix (e.g. "bull:myqueue:")
     * [2] custom id (or "")
     * [3] name
     * [4] timestamp
     * [5] parentKey (or null)
     * [6] parent dependencies key (or null)
     * [7] parent {id, queueKey} (or null)
     * [8] repeat job key (or null)
     * [9] deduplication key (or null)
     */
    public static byte[] buildAddJobArgs(String keyPrefix, String customId, String name,
                                         long timestamp, String parentKey, Map<String, Object> parent,
                                         String repeatJobKey, String deduplicationId) {
        return buildAddJobArgs(keyPrefix, customId, name, timestamp, parentKey, parent,
                repeatJobKey, deduplicationId, false);
    }

    /**
     * Builds BullMQ ARGV[1] msgpacked arguments array including optional {@code deferParentRelease}
     * (element 10, introduced in BullMQ v6.7 for race-free flow tree insertion).
     */
    public static byte[] buildAddJobArgs(String keyPrefix, String customId, String name,
                                         long timestamp, String parentKey, Map<String, Object> parent,
                                         String repeatJobKey, String deduplicationId, boolean deferParentRelease) {
        Object[] args = deferParentRelease
            ? new Object[]{
                keyPrefix != null ? keyPrefix : "",
                customId != null ? customId : "",
                name != null ? name : "",
                timestamp,
                parentKey,
                parentKey != null && !parentKey.isBlank() ? parentKey + ":dependencies" : null,
                parent,
                repeatJobKey,
                deduplicationId != null && !deduplicationId.isBlank() ? keyPrefix + "de:" + deduplicationId : null,
                Boolean.TRUE
            }
            : new Object[]{
                keyPrefix != null ? keyPrefix : "",
                customId != null ? customId : "",
                name != null ? name : "",
                timestamp,
                parentKey,
                parentKey != null && !parentKey.isBlank() ? parentKey + ":dependencies" : null,
                parent,
                repeatJobKey,
                deduplicationId != null && !deduplicationId.isBlank() ? keyPrefix + "de:" + deduplicationId : null
            };
        return pack(args);
    }

    /**
     * Encodes job options with BullMQ shortened keys.
     */
    public static Map<String, Object> encodeOpts(Map<String, Object> opts) {
        if (opts == null || opts.isEmpty()) {
            return Map.of();
        }
        boolean hasSpecialKey = false;
        for (String k : OPTS_ENCODE_MAP.keySet()) {
            if (opts.containsKey(k)) {
                hasSpecialKey = true;
                break;
            }
        }
        if (!hasSpecialKey) {
            return opts;
        }
        Map<String, Object> encoded = new HashMap<>(opts.size());
        for (Map.Entry<String, Object> entry : opts.entrySet()) {
            String key = OPTS_ENCODE_MAP.getOrDefault(entry.getKey(), entry.getKey());
            encoded.put(key, entry.getValue());
        }
        return encoded;
    }
}
