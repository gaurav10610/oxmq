package io.oxmq.lua;

import io.lettuce.core.RedisException;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import io.lettuce.core.api.sync.RedisCommands;
import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Manages loading, {@code --- @include} resolution, SHA-1 digest calculation, and high-performance
 * atomic execution of upstream BullMQ Lua scripts and OxMQ extension Lua scripts.
 */
public class LuaScriptManager {

    private static final Logger log = LoggerFactory.getLogger(LuaScriptManager.class);
    private static final Pattern INCLUDE_PATTERN = Pattern.compile("^---\\s*@include\\s+\"([^\"]+)\"\\s*$");

    private static final Map<LuaScript, String> STATIC_SCRIPT_SOURCES = new EnumMap<>(LuaScript.class);
    private static final Map<LuaScript, String> STATIC_SCRIPT_SHAS = new EnumMap<>(LuaScript.class);
    private static final Map<ExtensionLuaScript, String> STATIC_EXTENSION_SOURCES = new EnumMap<>(ExtensionLuaScript.class);
    private static final Map<ExtensionLuaScript, String> STATIC_EXTENSION_SHAS = new EnumMap<>(ExtensionLuaScript.class);

    static {
        loadStaticScripts();
        loadStaticExtensionScripts();
    }

    private final Map<LuaScript, String> scriptSources = STATIC_SCRIPT_SOURCES;
    private final Map<LuaScript, String> scriptShas = STATIC_SCRIPT_SHAS;
    private final Map<ExtensionLuaScript, String> extensionSources = STATIC_EXTENSION_SOURCES;
    private final Map<ExtensionLuaScript, String> extensionShas = STATIC_EXTENSION_SHAS;

    public LuaScriptManager() {
        // Scripts loaded statically once
    }

    private static void loadStaticScripts() {
        for (LuaScript script : LuaScript.values()) {
            try {
                String source = loadAndResolve(script.getResourcePath(), new HashSet<>());
                STATIC_SCRIPT_SOURCES.put(script, source);
                String sha = sha1Hex(source);
                STATIC_SCRIPT_SHAS.put(script, sha);
                log.debug("Loaded script {} with SHA-1: {}", script.name(), sha);
            } catch (Exception e) {
                throw new IllegalStateException("Failed to load script: " + script.getResourcePath(), e);
            }
        }
    }

    private static void loadStaticExtensionScripts() {
        for (ExtensionLuaScript script : ExtensionLuaScript.values()) {
            try {
                String source = loadAndResolve(script.getResourcePath(), new HashSet<>());
                STATIC_EXTENSION_SOURCES.put(script, source);
                String sha = sha1Hex(source);
                STATIC_EXTENSION_SHAS.put(script, sha);
                log.debug("Loaded extension script {} with SHA-1: {}", script.name(), sha);
            } catch (Exception e) {
                throw new IllegalStateException("Failed to load extension script: " + script.getResourcePath(), e);
            }
        }
    }

    /**
     * Reads a Lua script resource and recursively inlines {@code --- @include "..."} directives
     * while deduplicating repeated includes within the same top-level script. This lets OxMQ keep
     * upstream BullMQ Lua files byte-for-byte unmodified.
     */
    static String loadAndResolve(String resourcePath, Set<String> includedPaths) {
        String normalized = normalizeResourcePath(resourcePath);
        if (!includedPaths.add(normalized)) {
            return "";
        }

        String raw = readResource(normalized);
        String parentDir = parentDirectory(normalized);
        StringBuilder resolved = new StringBuilder(raw.length() + 1024);

        String[] lines = raw.split("\r?\n", -1);
        for (int i = 0; i < lines.length; i++) {
            String line = lines[i];
            Matcher matcher = INCLUDE_PATTERN.matcher(line);
            if (matcher.matches()) {
                String includeRef = matcher.group(1);
                if (!includeRef.endsWith(".lua")) {
                    includeRef = includeRef + ".lua";
                }
                String resolvedInclude = resolveIncludePath(parentDir, includeRef);
                String inlined = loadAndResolve(resolvedInclude, includedPaths);
                if (!inlined.isEmpty()) {
                    resolved.append(inlined);
                    if (inlined.charAt(inlined.length() - 1) != '\n') {
                        resolved.append('\n');
                    }
                }
            } else {
                resolved.append(line);
                if (i < lines.length - 1) {
                    resolved.append('\n');
                }
            }
        }
        return resolved.toString();
    }

    private static String resolveIncludePath(String parentDir, String includeRef) {
        String candidate = parentDir.isEmpty() ? includeRef : parentDir + "/" + includeRef;
        String normalized = normalizeResourcePath(candidate);
        if (LuaScriptManager.class.getClassLoader().getResource(normalized) != null) {
            return normalized;
        }
        // Fallback relative to lua/ root (matches BullMQ ScriptLoader convention)
        String rootFallback = normalizeResourcePath("lua/" + includeRef);
        if (LuaScriptManager.class.getClassLoader().getResource(rootFallback) != null) {
            return rootFallback;
        }
        throw new IllegalStateException("Missing included Lua script '" + includeRef
                + "' referenced from '" + parentDir + "' (tried " + normalized + " and " + rootFallback + ")");
    }

    private static String parentDirectory(String path) {
        int idx = path.lastIndexOf('/');
        return idx >= 0 ? path.substring(0, idx) : "";
    }

    private static String normalizeResourcePath(String path) {
        String[] parts = path.split("/");
        java.util.Deque<String> stack = new java.util.ArrayDeque<>();
        for (String part : parts) {
            if (part.isEmpty() || ".".equals(part)) {
                continue;
            }
            if ("..".equals(part)) {
                if (stack.isEmpty()) {
                    throw new IllegalStateException("Invalid Lua resource path traversal: " + path);
                }
                stack.removeLast();
            } else {
                stack.addLast(part);
            }
        }
        return String.join("/", stack);
    }

    private static String readResource(String resourcePath) {
        try (InputStream in = LuaScriptManager.class.getClassLoader().getResourceAsStream(resourcePath)) {
            if (in == null) {
                throw new IllegalStateException("Missing Lua script resource: " + resourcePath);
            }
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
                return reader.lines().collect(Collectors.joining("\n"));
            }
        } catch (IllegalStateException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("Failed to read Lua script resource: " + resourcePath, e);
        }
    }

    private static String sha1Hex(String source) throws Exception {
        MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
        byte[] hash = sha1.digest(source.getBytes(StandardCharsets.UTF_8));
        return HexFormat.of().formatHex(hash);
    }

    private static boolean isNoScript(Throwable t) {
        return t != null && t.getMessage() != null && t.getMessage().contains("NOSCRIPT");
    }

    /**
     * Executes a Lua script using EVALSHA with automatic fallback to EVAL on NOSCRIPT.
     * Note: Redis automatically caches the script on EVAL, so no separate SCRIPT LOAD is needed.
     */
    @SuppressWarnings("unchecked")
    public <T> T eval(StatefulRedisConnection<String, String> connection, LuaScript script,
                      ScriptOutputType outputType, String[] keys, String... args) {
        String sha = scriptShas.get(script);
        String source = scriptSources.get(script);
        RedisCommands<String, String> commands = connection.sync();

        try {
            return (T) commands.evalsha(sha, outputType, keys, args);
        } catch (RedisException e) {
            if (isNoScript(e)) {
                log.debug("Lua script {} SHA {} not cached in Redis, falling back to EVAL", script.name(), sha);
                return (T) commands.eval(source, outputType, keys, args);
            }
            throw e;
        }
    }

    /**
     * Executes a Lua script with binary arguments using EVALSHA with automatic fallback to EVAL on NOSCRIPT.
     */
    @SuppressWarnings("unchecked")
    public <T> T evalBinary(StatefulRedisConnection<String, byte[]> connection, LuaScript script,
                            ScriptOutputType outputType, String[] keys, byte[]... args) {
        String sha = scriptShas.get(script);
        String source = scriptSources.get(script);
        RedisCommands<String, byte[]> commands = connection.sync();

        try {
            return (T) commands.evalsha(sha, outputType, keys, args);
        } catch (RedisException e) {
            if (isNoScript(e)) {
                log.debug("Lua script {} SHA {} not cached in Redis, falling back to EVAL", script.name(), sha);
                return (T) commands.eval(source, outputType, keys, args);
            }
            throw e;
        }
    }

    /**
     * Executes a Lua script asynchronously with binary arguments using EVALSHA with automatic fallback to EVAL on NOSCRIPT.
     */
    @SuppressWarnings("unchecked")
    public <T> CompletableFuture<T> evalBinaryAsync(StatefulRedisConnection<String, byte[]> connection, LuaScript script,
                                                    ScriptOutputType outputType, String[] keys, byte[]... args) {
        String sha = scriptShas.get(script);
        String source = scriptSources.get(script);
        RedisAsyncCommands<String, byte[]> commands = connection.async();
        return ((io.lettuce.core.RedisFuture<T>) commands.evalsha(sha, outputType, keys, args))
                .toCompletableFuture()
                .exceptionallyCompose(ex -> {
                    Throwable cause = ex instanceof CompletionException ? ex.getCause() : ex;
                    if (isNoScript(cause)) {
                        log.debug("Lua script {} SHA {} not cached in Redis, falling back to EVAL", script.name(), sha);
                        return ((io.lettuce.core.RedisFuture<T>) commands.eval(source, outputType, keys, args))
                                .toCompletableFuture();
                    }
                    return CompletableFuture.failedFuture(cause != null ? cause : ex);
                });
    }

    public String getSource(LuaScript script) {
        return scriptSources.get(script);
    }

    public String getSha(LuaScript script) {
        return scriptShas.get(script);
    }

    /**
     * Executes an extension Lua script using EVALSHA with automatic fallback to EVAL on NOSCRIPT.
     */
    @SuppressWarnings("unchecked")
    public <T> T eval(StatefulRedisConnection<String, String> connection, ExtensionLuaScript script,
                      ScriptOutputType outputType, String[] keys, String... args) {
        String sha = extensionShas.get(script);
        String source = extensionSources.get(script);
        RedisCommands<String, String> commands = connection.sync();

        try {
            return (T) commands.evalsha(sha, outputType, keys, args);
        } catch (RedisException e) {
            if (isNoScript(e)) {
                log.debug("Extension script {} SHA {} not cached in Redis, falling back to EVAL", script.name(), sha);
                return (T) commands.eval(source, outputType, keys, args);
            }
            throw e;
        }
    }

    /**
     * Executes an extension Lua script with binary arguments using EVALSHA with automatic fallback to EVAL on NOSCRIPT.
     */
    @SuppressWarnings("unchecked")
    public <T> T evalBinary(StatefulRedisConnection<String, byte[]> connection, ExtensionLuaScript script,
                            ScriptOutputType outputType, String[] keys, byte[]... args) {
        String sha = extensionShas.get(script);
        String source = extensionSources.get(script);
        RedisCommands<String, byte[]> commands = connection.sync();

        try {
            return (T) commands.evalsha(sha, outputType, keys, args);
        } catch (RedisException e) {
            if (isNoScript(e)) {
                log.debug("Extension script {} SHA {} not cached in Redis, falling back to EVAL", script.name(), sha);
                return (T) commands.eval(source, outputType, keys, args);
            }
            throw e;
        }
    }

    /**
     * Executes an extension Lua script asynchronously using EVALSHA with automatic fallback to EVAL on NOSCRIPT.
     */
    @SuppressWarnings("unchecked")
    public <T> CompletableFuture<T> evalBinaryAsync(StatefulRedisConnection<String, byte[]> connection,
                                                    ExtensionLuaScript script, ScriptOutputType outputType,
                                                    String[] keys, byte[]... args) {
        String sha = extensionShas.get(script);
        String source = extensionSources.get(script);
        RedisAsyncCommands<String, byte[]> commands = connection.async();
        return ((io.lettuce.core.RedisFuture<T>) commands.evalsha(sha, outputType, keys, args))
                .toCompletableFuture()
                .exceptionallyCompose(ex -> {
                    Throwable cause = ex instanceof CompletionException ? ex.getCause() : ex;
                    if (isNoScript(cause)) {
                        log.debug("Extension script {} SHA {} not cached in Redis, falling back to EVAL", script.name(), sha);
                        return ((io.lettuce.core.RedisFuture<T>) commands.eval(source, outputType, keys, args))
                                .toCompletableFuture();
                    }
                    return CompletableFuture.failedFuture(cause != null ? cause : ex);
                });
    }

    public String getSource(ExtensionLuaScript script) {
        return extensionSources.get(script);
    }

    public String getSha(ExtensionLuaScript script) {
        return extensionShas.get(script);
    }
}
