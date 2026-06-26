package com.basicmq;


/**
 * @author: Linda
 * @date: 2026/6/23 16:45
 * @description: 消息实体 — Message.java
 */

public class Message {
    public String body;          // 消息内容
    public String key;           // 业务Key（用于路由）
    public int partition;        // 分区号

    public Message(String key, String body) {
        this.key = key;
        this.body = body;
    }

    @Override
    public String toString() {
        return "Message{key=" + key + ", body=" + body + ", partition=" + partition + "}";
    }
}
