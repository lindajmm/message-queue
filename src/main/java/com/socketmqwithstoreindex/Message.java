package com.socketmqwithstoreindex;


/**
 * @author: Linda
 * @date: 2026/6/23 18:04
 * @description: 消息实体 Message.java
 */
/*

import java.io.Serializable;

public class Message implements Serializable {
    private static final long serialVersionUID = 1L;

    public String key;
    public String body;
    public int partition;
    public long offset;              // 偏移量（存储层分配）

    public Message(String key, String body) {
        this.key = key;
        this.body = body;
    }

    public void setOffset(long offset) {
        this.offset = offset;
    }

    @Override
    public String toString() {

        return "Message{key=" + key + ", body=" + body + ", partition=" + partition + ", offset=" + offset + "}";
    }
}
*/



import java.io.*;

public class Message implements Serializable {
    private static final long serialVersionUID = 1L;

    private String key;
    private String body;
    private int partition;
    private long offset;

    public Message(String key, String body) {
        this.key = key;
        this.body = body;
        this.offset = 0;  // 默认值
    }
/*
    // ✅ 自定义序列化：强制写入 offset
    private void writeObject(ObjectOutputStream oos) throws IOException {
        oos.writeUTF(key);
        oos.writeUTF(body);
        oos.writeInt(partition);
        oos.writeLong(offset);  // ← 强制写入 offset
//        System.out.println("[Message] 序列化: offset=" + offset);
    }*/

/*    // ✅ 自定义反序列化：强制读取 offset
    private void readObject(ObjectInputStream ois) throws IOException, ClassNotFoundException {
        this.key = ois.readUTF();
        this.body = ois.readUTF();
        this.partition = ois.readInt();
        this.offset = ois.readLong();  // ← 强制读取 offset
//        System.out.println("[Message] 反序列化: offset=" + offset);
    }*/

    // Getter and Setter
    public String getKey() { return key; }
    public String getBody() { return body; }
    public int getPartition() { return partition; }
    public void setPartition(int partition) { this.partition = partition; }
    public long getOffset() { return offset; }
    public void setOffset(long offset) { this.offset = offset; }

    @Override
    public String toString() {
        return "Message{key=" + key + ", body=" + body + ", partition=" + partition + ", offset=" + offset + "}";
    }
}
