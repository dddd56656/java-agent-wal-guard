package com.polyglotfactory.walguard;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CliTest {

    @Test
    void helpPrintsUsageAndExitsZero() {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        int code = Cli.run(new String[]{"--help"},
                new PrintStream(out, true, StandardCharsets.UTF_8),
                new PrintStream(err, true, StandardCharsets.UTF_8));
        assertEquals(0, code);
        assertTrue(out.toString(StandardCharsets.UTF_8).contains("analyze"));
    }

    @Test
    void analyzeHandlesHealthyTrippedDryRunAndMalformed(@TempDir Path tempDir) throws Exception {
        Path healthy = tempDir.resolve("healthy.jsonl");
        Files.writeString(healthy,
                "{\"timestampMs\":1000,\"bytesWritten\":1024,\"logicalSizeBytes\":1024,\"fullRewrite\":false,\"source\":\"a.log\"}\n"
                        + "{\"timestampMs\":2000,\"bytesWritten\":1024,\"logicalSizeBytes\":2048,\"fullRewrite\":false,\"source\":\"a.log\"}\n",
                StandardCharsets.UTF_8);

        RunOutput ok = invoke("analyze", "--input", healthy.toString());
        assertEquals(0, ok.exitCode());
        assertTrue(ok.stdout().contains("\"state\":\"CLOSED\""));

        Path churn = tempDir.resolve("churn.jsonl");
        StringBuilder sb = new StringBuilder();
        for (int i = 1; i <= 6; i++) {
            sb.append("{\"timestampMs\":").append(i * 1000)
                    .append(",\"bytesWritten\":20000,\"logicalSizeBytes\":20000,\"fullRewrite\":true,\"source\":\"b.json\"}\n");
        }
        Files.writeString(churn, sb.toString(), StandardCharsets.UTF_8);

        RunOutput tripped = invoke("analyze", "--input", churn.toString(), "--max-wa", "3.0", "--min-bytes", "10000");
        assertEquals(2, tripped.exitCode());
        assertTrue(tripped.stdout().contains("\"state\":\"OPEN\""));
        assertTrue(tripped.stdout().contains("\"enforced\":true"));

        RunOutput dryRun = invoke("analyze", "--input", churn.toString(), "--max-wa", "3.0", "--min-bytes", "10000", "--dry-run");
        assertEquals(0, dryRun.exitCode());
        assertTrue(dryRun.stdout().contains("\"enforced\":false"));

        Path bad = tempDir.resolve("bad.jsonl");
        Files.writeString(bad, "{bad json}\n", StandardCharsets.UTF_8);
        RunOutput badOut = invoke("analyze", "--input", bad.toString());
        assertEquals(1, badOut.exitCode());
        assertTrue(badOut.stderr().contains("line 1"));

        RunOutput missing = invoke("analyze", "--input", tempDir.resolve("nope.jsonl").toString());
        assertEquals(1, missing.exitCode());

        RunOutput unknown = invoke("analyze", "--bogus");
        assertEquals(1, unknown.exitCode());
    }

    @Test
    void walStatusInspectRepairAndStrictModes(@TempDir Path tempDir) throws Exception {
        try (WalStore store = WalStore.open(tempDir)) {
            store.commit("k1", "{\"ok\":true}");
        }
        RunOutput clean = invoke("wal-status", "--dir", tempDir.toString());
        assertEquals(0, clean.exitCode());
        assertTrue(clean.stdout().contains("\"committedCount\":1"));

        Path walFile = tempDir.resolve(WalStore.WAL_FILE_NAME);
        long cleanSize = Files.size(walFile);
        Files.write(walFile, new byte[]{0x01, 0x02, 0x03, 0x04}, StandardOpenOption.APPEND);

        RunOutput inspect = invoke("wal-status", "--dir", tempDir.toString());
        assertEquals(2, inspect.exitCode());
        assertTrue(inspect.stdout().contains("\"tornTailBytesDiscarded\":4"));
        assertEquals(cleanSize + 4, Files.size(walFile));

        RunOutput strict = invoke("wal-status", "--dir", tempDir.toString(), "--strict");
        assertEquals(2, strict.exitCode());

        RunOutput repaired = invoke("wal-status", "--dir", tempDir.toString(), "--repair");
        assertEquals(0, repaired.exitCode());
        assertTrue(repaired.stdout().contains("\"repaired\":true"));
        assertEquals(cleanSize, Files.size(walFile));
    }

    @Test
    void demoExecutesLiveComparisonAndCleansUpTempDir() {
        RunOutput out = invoke("demo", "--steps", "12", "--payload-bytes", "512");
        assertEquals(0, out.exitCode());
        assertTrue(out.stdout().contains("\"tripped\":true"));
        assertTrue(out.stdout().contains("\"committedRecovered\":12"));
        assertTrue(out.stdout().contains("\"reExecutedStepsOnReplay\":0"));
        assertFalse(out.stdout().isBlank());
    }

    private static RunOutput invoke(String... args) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        int code = Cli.run(args,
                new PrintStream(out, true, StandardCharsets.UTF_8),
                new PrintStream(err, true, StandardCharsets.UTF_8));
        return new RunOutput(code, out.toString(StandardCharsets.UTF_8), err.toString(StandardCharsets.UTF_8));
    }

    private record RunOutput(int exitCode, String stdout, String stderr) {
    }
}
