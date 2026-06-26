package com.simplemq;


import java.io.Serializable;
import java.util.UUID;

//消息实体
public class Message implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String id;          // 消息唯一ID，用于幂等
    private final String topic;       // 主题
    private final int partition;      // 分区号
    private final String key;         // 业务Key，用于路由
    private final String body;        // 消息体
    private final long timestamp;     // 时间戳
    private long offset;              // 偏移量（存储层分配）

    public Message(String topic, int partition, String key, String body) {
        this.id = UUID.randomUUID().toString();
        this.topic = topic;
        this.partition = partition;
        this.key = key;
        this.body = body;
        this.timestamp = System.currentTimeMillis();
    }

    // Getters and Setters
    public String getId() { return id; }
    public String getTopic() { return topic; }
    public int getPartition() { return partition; }
    public String getKey() { return key; }
    public String getBody() { return body; }
    public long getTimestamp() { return timestamp; }
    public long getOffset() { return offset; }
    public void setOffset(long offset) { this.offset = offset; }

    @Override
    public String toString() {
        return String.format("Msg{id=%s, partition=%d, key=%s, body=%s, offset=%d}",
                id.substring(0, 8), partition, key, body, offset);
    }
}
