import java.nio.file.Files;
import java.nio.file.Path;
import jdk.internal.org.objectweb.asm.ClassReader;
import jdk.internal.org.objectweb.asm.ClassWriter;
import jdk.internal.org.objectweb.asm.Opcodes;
import jdk.internal.org.objectweb.asm.tree.*;

public class PatchLog implements Opcodes {
    public static void main(String[] args) throws Exception {
        String name = "org/apache/zookeeper/server/persistence/FileTxnLog";
        String request = "(Lorg/apache/zookeeper/server/Request;)";
        ClassNode log = new ClassNode();
        new ClassReader(name).accept(log, 0);
        int patched = 0;
        for (MethodNode method : log.methods) {
            if (!method.name.equals("append") || !method.desc.equals(request + "Z")) continue;
            for (AbstractInsnNode insn : method.instructions.toArray()) {
                if (insn.getOpcode() == IRETURN && insn.getPrevious().getOpcode() == ICONST_1) {
                    InsnList call = new InsnList();
                    call.add(new VarInsnNode(ALOAD, 1));
                    call.add(new MethodInsnNode(INVOKESTATIC, "elsm/ZkWalHook", "afterAppend",
                                                request + "V", false));
                    method.instructions.insertBefore(insn.getPrevious(), call);
                    patched++;
                }
            }
        }
        if (patched != 1) throw new IllegalStateException("Unexpected append bytecode");
        ClassWriter writer = new ClassWriter(0);
        log.accept(writer);
        Path output = Path.of(args[0], name + ".class");
        Files.createDirectories(output.getParent());
        Files.write(output, writer.toByteArray());
    }
}
