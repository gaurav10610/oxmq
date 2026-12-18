package io.oxmq.lua;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class LuaScriptManagerTest {

    private static final Pattern SUFFIX_PATTERN = Pattern.compile("-(\\d+)\\.lua$");
    private static final Pattern KEYS_INDEX_PATTERN = Pattern.compile("KEYS\\[(\\d+)\\]");

    @Test
    void testAllUpstreamBullMqScriptsLoadResolveAndMatchKeySuffix() {
        LuaScriptManager manager = new LuaScriptManager();
        assertThat(LuaScript.values()).hasSize(64);

        for (LuaScript script : LuaScript.values()) {
            String source = manager.getSource(script);
            String sha = manager.getSha(script);

            assertThat(source)
                    .as("Script %s must load cleanly", script.name())
                    .isNotNull()
                    .isNotBlank()
                    .doesNotContain("--- @include");
            assertThat(sha).isNotNull().hasSize(40);

            Matcher suffix = SUFFIX_PATTERN.matcher(script.getResourcePath());
            assertThat(suffix.find()).as("Filename %s must end with -N.lua", script.getResourcePath()).isTrue();
            assertThat(Integer.parseInt(suffix.group(1)))
                    .as("Enum key count must match filename suffix for %s", script.name())
                    .isEqualTo(script.getNumberOfKeys());
        }
    }

    @Test
    void testAllExtensionScriptsLoadAndMatchDeclaredKeyCounts() {
        LuaScriptManager manager = new LuaScriptManager();
        assertThat(ExtensionLuaScript.values()).hasSize(12);

        for (ExtensionLuaScript script : ExtensionLuaScript.values()) {
            String source = manager.getSource(script);
            String sha = manager.getSha(script);

            assertThat(source)
                    .as("Extension script %s must load cleanly", script.name())
                    .isNotNull()
                    .isNotBlank()
                    .doesNotContain("--- @include");
            assertThat(sha).isNotNull().hasSize(40);

            Matcher suffix = SUFFIX_PATTERN.matcher(script.getResourcePath());
            assertThat(suffix.find()).as("Extension filename %s must end with -N.lua", script.getResourcePath()).isTrue();
            assertThat(Integer.parseInt(suffix.group(1)))
                    .as("Extension key count must match filename suffix for %s", script.name())
                    .isEqualTo(script.getNumberOfKeys());

            Matcher keysMatcher = KEYS_INDEX_PATTERN.matcher(source);
            int maxKeyIndex = 0;
            while (keysMatcher.find()) {
                maxKeyIndex = Math.max(maxKeyIndex, Integer.parseInt(keysMatcher.group(1)));
            }
            assertThat(maxKeyIndex)
                    .as("Highest KEYS[i] index in %s must match declared key count", script.name())
                    .isEqualTo(script.getNumberOfKeys());
        }
    }

    @Test
    void testUpstreamBullMqScriptsMatchUnmodifiedSha256Manifest() throws Exception {
        ClassLoader cl = LuaScriptManager.class.getClassLoader();
        try (InputStream manifestStream = cl.getResourceAsStream("lua/BULLMQ_LUA_SHA256SUMS")) {
            assertThat(manifestStream).as("lua/BULLMQ_LUA_SHA256SUMS must exist").isNotNull();
            String manifest = new BufferedReader(new InputStreamReader(manifestStream, StandardCharsets.UTF_8))
                    .lines().collect(Collectors.joining("\n"));
            String[] lines = manifest.split("\n");
            assertThat(lines).hasSize(136); // 64 command scripts + 72 includes from BullMQ v6.7.16

            MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
            for (String line : lines) {
                String trimmed = line.trim();
                if (trimmed.isEmpty()) continue;
                String[] parts = trimmed.split("\\s+", 2);
                assertThat(parts).hasSize(2);
                String expectedHash = parts[0];
                String relativePath = parts[1];
                assertThat(relativePath).doesNotStartWith("extensions/");

                try (InputStream fileIn = cl.getResourceAsStream("lua/" + relativePath)) {
                    assertThat(fileIn).as("Missing resource lua/%s", relativePath).isNotNull();
                    byte[] bytes = fileIn.readAllBytes();
                    String actualHash = HexFormat.of().formatHex(sha256.digest(bytes));
                    assertThat(actualHash)
                            .as("Upstream BullMQ script lua/%s must remain unmodified byte-for-byte", relativePath)
                            .isEqualTo(expectedHash);
                }
            }
        }
    }
}
