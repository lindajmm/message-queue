package com.simplemq;


import java.io.*;
import java.util.concurrent.ConcurrentHashMap;


/**
 * @author: Linda
 * @date: 2026/6/23 16:16
 * @description: 偏移量管理器 (OffsetManager.java)
 * 记录每个消费者组在每个分区的消费进度，实现手动提交ACK。
 */
public class OffsetManager {
    private static final String OFFSET_DIR = "./mq_data/offsets/";
    private final String consumerGroup;
    private final ConcurrentHashMap<String, Long> offsetMap = new ConcurrentHashMap<>();

    public OffsetManager(String consumerGroup) throws IOException {
        this.consumerGroup = consumerGroup;
        File dir = new File(OFFSET_DIR + consumerGroup);
        if (!dir.exists()) dir.mkdirs();
        loadOffsets();
    }

    /**
     * 获取某个分区的已消费偏移量
     */
    public long getOffset(String topic, int partition) {
        String key = topic + "-" + partition;
        return offsetMap.getOrDefault(key, 0L);
    }

    /**
     * 提交偏移量（模拟手动ACK）
     */
    public synchronized void commitOffset(String topic, int partition, long offset) throws IOException {
        String key = topic + "-" + partition;
        offsetMap.put(key, offset + 1);  // 提交的是"下次要消费的位置"
        saveOffsets();
    }

    /**
     * 从磁盘加载偏移量
     */
    private void loadOffsets() throws IOException {
        File file = new File(OFFSET_DIR + consumerGroup + "/offsets.dat");
        if (!file.exists()) return;
        try (ObjectInputStream ois = new ObjectInputStream(new FileInputStream(file))) {
            @SuppressWarnings("unchecked")
            ConcurrentHashMap<String, Long> loaded = (ConcurrentHashMap<String, Long>) ois.readObject();
            offsetMap.putAll(loaded);
        } catch (ClassNotFoundException e) {
            throw new IOException("加载偏移量失败", e);
        }
    }

    /**
     * 持久化偏移量到磁盘
     */
    private void saveOffsets() throws IOException {
        File file = new File(OFFSET_DIR + consumerGroup + "/offsets.dat");
        try (ObjectOutputStream oos = new ObjectOutputStream(new FileOutputStream(file))) {
            oos.writeObject(offsetMap);
        }
    }
}
