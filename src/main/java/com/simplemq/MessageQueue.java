package com.simplemq;


import java.io.IOException;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicLong;


/**
 * @author: Linda
 * @date: 2026/6/23 16:15
 * @description: 分区队列 (MessageQueue.java)
 * 封装了存储层，并提供内存缓存提升性能。
 */
public class MessageQueue {
    private final String topic;
    private final int partition;
    private final MessageStore store;
    private final ConcurrentLinkedQueue<Message> memoryCache; // 内存缓存
    private final AtomicLong lastOffset;

    public MessageQueue(String topic, int partition) throws IOException {
        this.topic = topic;
        this.partition = partition;
        this.store = new MessageStore(topic, partition);
        this.memoryCache = new ConcurrentLinkedQueue<>();
        this.lastOffset = new AtomicLong(store.getCurrentOffset());
    }

    /**
     * 发送消息到队列（同步写入磁盘）
     */
    public long send(Message msg) throws IOException {
        long offset = store.append(msg);
        memoryCache.offer(msg);  // 加入内存缓存，供快速消费
        lastOffset.set(offset);
        return offset;
    }

    /**
     * 拉取消息（先从内存取，内存没有则从磁盘读）
     */
    public Message poll(long offset) throws IOException {
        // 先尝试从内存取
        for (Message msg : memoryCache) {
            if (msg.getOffset() == offset) {
                memoryCache.remove(msg);
                return msg;
            }
        }
        // 内存没有，从磁盘读（模拟冷读）
        return store.read(offset);
    }

    public String getTopic() { return topic; }
    public int getPartition() { return partition; }
    public long getLastOffset() { return lastOffset.get(); }
    public void close() throws IOException { store.close(); }
}
