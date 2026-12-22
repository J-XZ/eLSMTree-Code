import java.io.ByteArrayOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.List;
import org.apache.jute.BinaryOutputArchive;
import org.apache.jute.Record;
import org.apache.zookeeper.ZooDefs.OpCode;
import org.apache.zookeeper.server.Request;
import org.apache.zookeeper.server.persistence.FileTxnSnapLog;
import org.apache.zookeeper.txn.*;

public class ZkWalHookTest {
    private static final String PATH = "/a/b0/p1/000123.ldb";
    private static FileTxnSnapLog wal;
    private static int id;
    private static Path log, marker;

    private static CreateTxn create(String path) {
        return new CreateTxn(path, new byte[0], List.of(), false, 1);
    }

    private static void append(int type, Record txn) throws Exception {
        TxnHeader hdr = new TxnHeader(1, ++id, id, 1, type);
        if (!wal.append(new Request(hdr, txn, null))) throw new AssertionError("append failed");
    }

    private static void check(String expected) throws Exception {
        for (Path path : List.of(log, marker)) {
            String actual = Files.exists(path) ? Files.readString(path) : "";
            if (!actual.equals(expected)) throw new AssertionError(path + " contained " + actual);
        }
    }

    private static void run(Path dir) throws Exception {
        Path control = dir.resolve("control");
        log = dir.resolve("log");
        marker = dir.resolve("marker");
        String config = "point=zk_create_log\npartition=1\nslot=0\ntarget_hit=2\nlog_file=" + log
                + "\nkill_cmd=cp \"$WAL_TEST_DIR/log\" \"$WAL_TEST_DIR/marker\"\n";
        append(OpCode.create, create(PATH));
        Files.writeString(control, config);
        FileTime time = Files.getLastModifiedTime(control);
        append(OpCode.create, create(PATH + "/extra"));
        append(OpCode.create, create("/a/b2/p1/file"));
        append(OpCode.create, create("/a/b0/p2/file"));
        append(OpCode.delete, new DeleteTxn(PATH));
        append(OpCode.create, create(PATH));
        check("");
        append(OpCode.create2, create(PATH));
        if (System.getenv("ELSM_ZK_FAULT_CONTROL_FILE") == null) {
            check("");
            return;
        }
        String expected = "FAULT_TRIGGERED point=zk_create_log hit=2 partition=1 slot=0 pid=0 detail=000123.ldb\n";
        check(expected);
        append(OpCode.create, create(PATH));
        check(expected);
        Files.writeString(control, config.replace("create", "delete"));
        Files.setLastModifiedTime(control, time);
        append(OpCode.delete, new DeleteTxn(PATH));
        check(expected);
        append(OpCode.delete, new DeleteTxn(PATH));
        expected += "FAULT_TRIGGERED point=zk_delete_log hit=2 partition=1 slot=0 pid=0 detail=000123.ldb\n";
        check(expected);
        Files.setLastModifiedTime(control, FileTime.fromMillis(time.toMillis() + 5000));
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        new DeleteTxn(PATH).serialize(BinaryOutputArchive.getArchive(bytes), "txn");
        Txn child = new Txn(OpCode.delete, bytes.toByteArray());
        append(OpCode.multi, new MultiTxn(List.of(child, child, child)));
        expected += "FAULT_TRIGGERED point=zk_delete_log hit=2 partition=1 slot=0 pid=0 detail=000123.ldb\n";
        check(expected);
        Files.writeString(control, config.replace("partition=1", "partition=-1")
                .replace("slot=0", "slot=-1") + "pid=42\n");
        append(OpCode.create, create(PATH));
        check(expected);
        append(OpCode.createTTL, new CreateTTLTxn("/other/b12/p34/item", new byte[0], List.of(), 1, 100));
        check(expected + "FAULT_TRIGGERED point=zk_create_log hit=2 partition=34 slot=12 pid=42 detail=item\n");
    }

    public static void main(String[] args) throws Exception {
        Path dir = Files.createDirectories(Path.of(args[0]));
        wal = new FileTxnSnapLog(dir.toFile(), dir.toFile());
        try {
            run(dir);
            wal.commit();
        } finally {
            wal.close();
        }
        System.out.println("PASS ZkWalHookTest " + dir.getFileName());
    }
}
