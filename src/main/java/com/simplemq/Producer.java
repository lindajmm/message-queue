package com.simplemq;


import java.io.IOException;
import java.util.HashMap;
import java.util.Map;


/**
 * @author: Linda
 * @date: 2026/6/23 16:16
 * @description:
 */
public class Producer {
    private final Map<String, MessageQueue> queues = new HashMap<>();

    /**
     * 注册一个队列（通常由Broker管理）
     */
    public void registerQueue(String topic, int partition, MessageQueue queue) {
        String key = topic + "-" + partition;
        queues.put(key, queue);
    }

    /**
     * 发送消息（根据Key取模路由到分区）
     */
    public long send(String topic, String key, String body) throws IOException {
        int partition = selectPartition(topic, key);
        Message msg = new Message(topic, partition, key, body);
        MessageQueue queue = getQueue(topic, partition);
        if (queue == null) {
            throw new IOException("队列不存在: " + topic + "-" + partition);
        }
        System.out.println("[Producer] 发送消息: key=" + key + ", partition=" + partition);
        return queue.send(msg);
    }

    /**
     * 简单分区选择算法：对Key做哈希取模
     */
    private int selectPartition(String topic, String key) {
        // 固定分区数为3，实际生产环境会动态获取
        int partitionCount = 3;
        return Math.abs(key.hashCode()) % partitionCount;
    }

    private MessageQueue getQueue(String topic, int partition) {
        return queues.get(topic + "-" + partition);
    }
}
