package com.socketmq;


/**
 * @author: Linda
 * @date: 2026/6/23 18:04
 * @description: 消息实体 Message.java
 */

import java.io.Serializable;

public class Message implements Serializable {
    private static final long serialVersionUID = 1L;

    public String key;
    public String body;
    public int partition;

    public Message(String key, String body) {
        this.key = key;
        this.body = body;
    }

    @Override
    public String toString() {
        return "Message{key=" + key + ", body=" + body + ", partition=" + partition + "}";
    }
}
