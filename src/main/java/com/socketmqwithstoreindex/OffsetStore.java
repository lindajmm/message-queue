package com.socketmqwithstoreindex;



import java.io.*;
import java.nio.file.*;
import java.util.concurrent.ConcurrentHashMap;


/**
 * @author: Linda
 * @date: 2026/6/24 15:07
 * @description:
 */
public class OffsetStore {
    private static final String OFFSET_DIR = "./mq_data/offsets/";
    private final ConcurrentHashMap<String, Long> offsets = new ConcurrentHashMap<>();

    public OffsetStore() throws IOException {
        Path dir = Paths.get(OFFSET_DIR);
        Files.createDirectories(dir);
        loadOffsets();
//        System.out.println("[OffsetStore] 初始化完成，当前偏移量: " + offsets);
    }

    public long getOffset(String consumerId, int partition) {
        String key = consumerId + "-" + partition;
        long offset = offsets.getOrDefault(key, 0L);
//        System.out.println("[OffsetStore] 查询: " + key + " -> " + offset);
        return offset;
    }

    public synchronized void commitOffset(String consumerId, int partition, long offset) throws IOException {
        String key = consumerId + "-" + partition;
        long nextOffset =  offset + 1;
        System.out.println("[OffsetStore] commitOffset: " + key + " -> " + nextOffset);
        System.out.println("保存前 [OffsetStore] Offset: " + key + " -> " + offsets);
        offsets.put(key, nextOffset);  // 存的是"下一次要消费的位置"
        saveOffsets();

        System.out.println("保存后 [OffsetStore] Offset: " + key + " -> " + offsets);
        // ✅ 读取刚写入的数据验证
        long saved = offsets.get(key);
        System.out.println("[OffsetStore] 写入: " + key + " -> " + nextOffset + ", 验证读取: " + saved);
    }

    @SuppressWarnings("unchecked")
    private void loadOffsets() throws IOException {
        /*Path file = Paths.get(OFFSET_DIR, "offsets.dat");
        if (!Files.exists(file)) return;
        try (ObjectInputStream ois = new ObjectInputStream(Files.newInputStream(file))) {
            offsets.putAll((ConcurrentHashMap<String, Long>) ois.readObject());
        } catch (ClassNotFoundException e) {
            throw new IOException("加载偏移量失败", e);
        }*/
        Path file = Paths.get(OFFSET_DIR, "offsets.dat");
        if (!Files.exists(file)) {
            System.out.println("[OffsetStore] offsets.dat 不存在，初始化空 Map");
            return;
        }
        try (ObjectInputStream ois = new ObjectInputStream(Files.newInputStream(file))) {
            ConcurrentHashMap<String, Long> loaded = (ConcurrentHashMap<String, Long>) ois.readObject();
            offsets.clear();
            offsets.putAll(loaded);
//            System.out.println("[OffsetStore] 加载偏移量: " + offsets);
        } catch (ClassNotFoundException e) {
            throw new IOException("加载偏移量失败", e);
        }
    }

    private void saveOffsets() throws IOException {
     /*   Path file = Paths.get(OFFSET_DIR, "offsets.dat");
        try (ObjectOutputStream oos = new ObjectOutputStream(Files.newOutputStream(file))) {
            oos.writeObject(offsets);
        }*/
        Path file = Paths.get(OFFSET_DIR, "offsets.dat");
        try (ObjectOutputStream oos = new ObjectOutputStream(Files.newOutputStream(file))) {
            oos.writeObject(offsets);
            oos.flush();
//            System.out.println("[OffsetStore] 保存偏移量: " + offsets);
        } catch (IOException e) {
            System.err.println("[OffsetStore] 保存失败: " + e.getMessage());
            throw e;
        }
    }
}
