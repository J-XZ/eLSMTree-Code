package elsm;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.jute.Record;
import org.apache.zookeeper.ZooDefs.OpCode;
import org.apache.zookeeper.server.ByteBufferInputStream;
import org.apache.zookeeper.server.Request;
import org.apache.zookeeper.txn.*;
import static java.nio.file.StandardOpenOption.*;

public final class ZkWalHook {
    private static final String CONTROL = System.getenv("ELSM_ZK_FAULT_CONTROL_FILE");
    private static final Pattern PATH = Pattern.compile("/[^/]+/b([0-9]+)/p([0-9]+)/([^/]+)");
    private static FileTime modified;
    private static String content;
    private static ZkWalHook active;

    private final String point, command;
    private final int partition, slot, target, pid;
    private final Path log;
    private int hits;

    private ZkWalHook(String text) {
        Map<String, String> fields = new HashMap<>();
        for (String line : text.lines().toArray(String[]::new)) {
            if (line.isBlank()) continue;
            int split = line.indexOf('=');
            fields.put(line.substring(0, split).trim(), line.substring(split + 1).trim());
        }
        point = fields.get("point");
        partition = Integer.parseInt(fields.get("partition"));
        slot = Integer.parseInt(fields.get("slot"));
        target = Integer.parseInt(fields.get("target_hit"));
        pid = Integer.parseInt(fields.getOrDefault("pid", "0"));
        log = Path.of(fields.get("log_file"));
        command = fields.get("kill_cmd");
        if (!log.isAbsolute() || target <= 0 || partition < -1 || slot < -1 ||
            command == null || command.isBlank() ||
            !("zk_create_log".equals(point) || "zk_delete_log".equals(point))) {
            throw new IllegalArgumentException("Invalid fault control");
        }
    }

    public static void afterAppend(Request request) {
        if (CONTROL == null || CONTROL.isBlank()) return;
        try {
            inspect(Path.of(CONTROL), request);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException | RuntimeException e) {
            System.err.println("ZK WAL hook skipped: " + e);
        }
    }

    private static synchronized void inspect(Path file, Request request)
            throws IOException, InterruptedException {
        if (!Files.isRegularFile(file) || !Files.isReadable(file)) return;
        FileTime time = Files.getLastModifiedTime(file);
        String text = Files.readString(file);
        if (!time.equals(Files.getLastModifiedTime(file))) return;
        if (!time.equals(modified) || !text.equals(content)) {
            modified = time;
            content = text;
            active = null;
            active = new ZkWalHook(text);
        }
        if (active == null || active.hits == active.target) return;
        Record record = request.getTxn();
        if (request.type == OpCode.multi && record instanceof MultiTxn) {
            for (Txn txn : ((MultiTxn) record).getTxns()) {
                Record child;
                switch (txn.getType()) {
                    case OpCode.create:
                    case OpCode.create2: child = new CreateTxn(); break;
                    case OpCode.createTTL: child = new CreateTTLTxn(); break;
                    case OpCode.delete: child = new DeleteTxn(); break;
                    default: continue;
                }
                ByteBufferInputStream.byteBuffer2Record(ByteBuffer.wrap(txn.getData()), child);
                active.match(txn.getType(), child);
                if (active.hits == active.target) break;
            }
        } else {
            active.match(request.type, record);
        }
    }

    private void match(int type, Record txn) throws IOException, InterruptedException {
        String path;
        if (point.equals("zk_delete_log")) {
            if (type != OpCode.delete || !(txn instanceof DeleteTxn)) return;
            path = ((DeleteTxn) txn).getPath();
        } else if (type == OpCode.createTTL && txn instanceof CreateTTLTxn) {
            path = ((CreateTTLTxn) txn).getPath();
        } else if ((type == OpCode.create || type == OpCode.create2) && txn instanceof CreateTxn) {
            path = ((CreateTxn) txn).getPath();
        } else {
            return;
        }
        Matcher m = PATH.matcher(path);
        if (!m.matches()) return;
        int s = Integer.parseInt(m.group(1));
        int p = Integer.parseInt(m.group(2));
        if ((slot != -1 && slot != s) || (partition != -1 && partition != p)) return;
        if (++hits != target) return;
        String line = "FAULT_TRIGGERED point=" + point + " hit=" + hits + " partition=" + p
                + " slot=" + s + " pid=" + pid + " detail=" + m.group(3) + "\n";
        try (FileChannel channel = FileChannel.open(log, CREATE, WRITE, APPEND)) {
            ByteBuffer bytes = StandardCharsets.UTF_8.encode(line);
            while (bytes.hasRemaining()) channel.write(bytes);
            channel.force(true);
        }
        Process process = new ProcessBuilder("/bin/sh", "-c", command).inheritIO().start();
        try {
            if (!process.waitFor(5, TimeUnit.SECONDS)) {
                System.err.println("ZK WAL hook command timed out");
            } else if (process.exitValue() != 0) {
                System.err.println("ZK WAL hook command exited " + process.exitValue());
            }
        } finally {
            if (process.isAlive()) {
                process.descendants().forEach(ProcessHandle::destroyForcibly);
                process.destroyForcibly();
            }
        }
    }
}
