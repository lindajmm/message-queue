package com.simplemq;



import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.locks.ReentrantReadWriteLock;


/**
 * @author: Linda
 * @date: 2026/6/23 16:14
 * @description: 持久化存储层 (MessageStore.java)
 * 这是最核心的底层组件，负责顺序写磁盘和按偏移量读取。
 */
public class MessageStore {
    private static final String STORE_DIR = "./mq_data/";
    private final String topic;
    private final int partition;
    private final File dataFile;
    private final FileChannel writeChannel;
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    private long currentOffset = 0;

    public MessageStore(String topic, int partition) throws IOException {
        this.topic = topic;
        this.partition = partition;
        File dir = new File(STORE_DIR + topic + "/partition-" + partition);
        if (!dir.exists()) dir.mkdirs();

        this.dataFile = new File(dir, "data.log");
        // 以追加模式打开文件
        @SuppressWarnings("resource")
        FileOutputStream fos = new FileOutputStream(dataFile, true);
        this.writeChannel = fos.getChannel();

        // 如果文件已存在，读取已有消息数量作为初始偏移量
        if (dataFile.exists() && dataFile.length() > 0) {
            // 简单方案：按消息条数计算偏移量，实际生产环境会用更复杂的索引
            this.currentOffset = countMessages(dataFile);
        }
    }

    /**
     * 写入消息（顺序追加，模拟刷盘）
     */
    public long append(Message msg) throws IOException {
        lock.writeLock().lock();
        try {
            long offset = currentOffset++;
            msg.setOffset(offset);

            // 序列化消息为字节数组
            byte[] data = serialize(msg);
            ByteBuffer buffer = ByteBuffer.allocate(4 + data.length);
            buffer.putInt(data.length);  // 写入消息长度（定长头）
            buffer.put(data);            // 写入消息体
            buffer.flip();

            // 同步写入文件（模拟持久化）
            while (buffer.hasRemaining()) {
                writeChannel.write(buffer);
            }
            // 强制刷盘（模拟同步刷盘）
            writeChannel.force(true);

            System.out.println("[Store] 消息已持久化: offset=" + offset);
            return offset;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * 从指定偏移量开始读取消息（模拟零拷贝）
     */
    public Message read(long offset) throws IOException {
        lock.readLock().lock();
        try (RandomAccessFile raf = new RandomAccessFile(dataFile, "r");
             FileChannel channel = raf.getChannel()) {

            long pos = findPosition(offset);
            if (pos < 0) return null;

            channel.position(pos);
            ByteBuffer lenBuf = ByteBuffer.allocate(4);
            if (channel.read(lenBuf) < 4) return null;
            lenBuf.flip();
            int msgLen = lenBuf.getInt();

            ByteBuffer dataBuf = ByteBuffer.allocate(msgLen);
            while (dataBuf.hasRemaining()) {
                if (channel.read(dataBuf) < 0) return null;
            }
            dataBuf.flip();
            return deserialize(offset, dataBuf);
        } catch (ClassNotFoundException e) {
            throw new RuntimeException(e);
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * 获取当前最大的偏移量
     */
    public long getCurrentOffset() {
        return currentOffset;
    }

    /**
     * 关闭存储层
     */
    public void close() throws IOException {
        writeChannel.close();
    }

    // ---------- 私有辅助方法 ----------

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
            msg.setOffset(offset);
            return msg;
        }
    }

    /**
     * 通过扫描文件找到指定偏移量的位置（稀疏索引的简化版）
     */
    private long findPosition(long targetOffset) throws IOException {
        try (RandomAccessFile raf = new RandomAccessFile(dataFile, "r");
             FileChannel channel = raf.getChannel()) {

            long position = 0;
            long currentOffset = 0;
            ByteBuffer lenBuf = ByteBuffer.allocate(4);

            while (channel.position() < channel.size()) {
                if (currentOffset == targetOffset) {
                    return position;
                }
                lenBuf.clear();
                if (channel.read(lenBuf) < 4) break;
                lenBuf.flip();
                int msgLen = lenBuf.getInt();
                position = channel.position();
                channel.position(position + msgLen);
                currentOffset++;
            }
            return -1;
        }
    }

    /**
     * 统计文件中的消息条数
     */
    private long countMessages(File file) throws IOException {
        try (RandomAccessFile raf = new RandomAccessFile(file, "r");
             FileChannel channel = raf.getChannel()) {
            long count = 0;
            ByteBuffer lenBuf = ByteBuffer.allocate(4);
            while (channel.position() < channel.size()) {
                lenBuf.clear();
                if (channel.read(lenBuf) < 4) break;
                lenBuf.flip();
                int msgLen = lenBuf.getInt();
                channel.position(channel.position() + msgLen);
                count++;
            }
            return count;
        }
    }
}
