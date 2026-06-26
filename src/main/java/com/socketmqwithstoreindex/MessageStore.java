package com.socketmqwithstoreindex;



import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * @author: Linda
 * @date: 2026/6/24 15:01
 * @description:
 */

public class MessageStore {
    private static final String STORE_DIR = "./mq_data/";
    private final String topic;
    private final int partition;
    private final Path dataFilePath;
    private final Path indexFilePath;
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    // 内存索引：offset -> 文件中的物理位置
    private final ConcurrentHashMap<Long, Long> offsetIndex = new ConcurrentHashMap<>();
    private long nextOffset = 0;

    public MessageStore(String topic, int partition) throws IOException {
        this.topic = topic;
        this.partition = partition;

        Path dir = Paths.get(STORE_DIR, topic, "partition-" + partition);
        Files.createDirectories(dir);

        this.dataFilePath = dir.resolve("data.log");
        this.indexFilePath = dir.resolve("index.dat");

        loadIndex();
    }

    /**
     * 追加写入消息（顺序写 + 同步刷盘）
     */
    public long append(Message msg) throws IOException {
        lock.writeLock().lock();
        try (FileChannel channel = FileChannel.open(dataFilePath,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND, StandardOpenOption.WRITE)) {

            long offset = nextOffset++;
            long position = channel.size();

//            System.out.println("[Store] 写入前 msg.offset=" + msg.getOffset());

            // ✅ 关键：把 offset 设置到 Message 对象中
            msg.setOffset(offset);

//            System.out.println("[Store] 写入后 msg.offset=" + msg.getOffset());

            // 保存索引：offset -> position
            offsetIndex.put(offset, position);

            // 序列化消息
            byte[] data = serialize(msg);
            ByteBuffer buffer = ByteBuffer.allocate(4 + data.length);
            buffer.putInt(data.length);
            buffer.put(data);
            buffer.flip();

            // 写入数据
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
            // 强制刷盘（同步持久化）
            channel.force(true);

            // 更新索引文件
            saveIndex();

//            System.out.println("[Store] 持久化: 分区" + partition + " offset=" + offset);
            return offset;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * 根据偏移量读取消息
     */
    public Message read(long offset) throws IOException {
        lock.readLock().lock();
        try {
            Long position = offsetIndex.get(offset);
            if (position == null) return null;

            try (FileChannel channel = FileChannel.open(dataFilePath, StandardOpenOption.READ)) {
                channel.position(position);

                // 读长度
                ByteBuffer lenBuf = ByteBuffer.allocate(4);
                channel.read(lenBuf);
                lenBuf.flip();
                int msgLen = lenBuf.getInt();

                // 读数据
                ByteBuffer dataBuf = ByteBuffer.allocate(msgLen);
                while (dataBuf.hasRemaining()) {
                    channel.read(dataBuf);
                }
                dataBuf.flip();

                try {
                    return deserialize(offset, dataBuf);
                } catch (ClassNotFoundException e) {
                    throw new RuntimeException(e);
                }
            }
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * 获取当前最大偏移量
     */
    public long getNextOffset() {
        return nextOffset;
    }

    private byte[] serialize(Message msg) throws IOException {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
             ObjectOutputStream oos = new ObjectOutputStream(baos)) {
            oos.writeObject(msg);
            return baos.toByteArray();
        }
    }

    private Message deserialize(long offset, ByteBuffer buf) throws IOException, ClassNotFoundException {
        try (ByteArrayInputStream bais = new ByteArrayInputStream(buf.array());
             ObjectInputStream ois = new ObjectInputStream(bais)) {
            Message msg = (Message) ois.readObject();
//            msg.partition = this.partition;  // 恢复分区信息
//            msg.partition =;  // 恢复分区信息
       /*     // ✅ 关键：反序列化时设置 offset
       //6-26 Answer: 这里不设置offset也可以， 因为在序列化的时候设置了offset
            msg.setPartition(this.partition);
            msg.setOffset(offset);*/
            System.out.println("[Store] 反序列化:partition= "+msg.getPartition()+", offset=" + offset + ", msg.offset=" + msg.getOffset());

            return msg;
        }
    }

    @SuppressWarnings("unchecked")
    private void loadIndex() throws IOException {
        if (!Files.exists(indexFilePath)) return;
        try (ObjectInputStream ois = new ObjectInputStream(Files.newInputStream(indexFilePath))) {
            offsetIndex.putAll((ConcurrentHashMap<Long, Long>) ois.readObject());
            nextOffset = (long) ois.readObject();
        } catch (ClassNotFoundException e) {
            throw new IOException("加载索引失败", e);
        }
    }

    private void saveIndex() throws IOException {
        try (ObjectOutputStream oos = new ObjectOutputStream(Files.newOutputStream(indexFilePath))) {
            oos.writeObject(offsetIndex);
            oos.writeObject(nextOffset);
        }
    }
}
