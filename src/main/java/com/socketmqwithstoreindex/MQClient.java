package com.socketmqwithstoreindex;


import java.io.EOFException;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.net.Socket;
import java.util.List;


/**
 * @author: Linda
 * @date: 2026/6/23 18:06
 * @description:
 */
public class MQClient implements AutoCloseable {
    private final Socket socket;
    private final ObjectOutputStream out;
    private final ObjectInputStream in;

    public MQClient(String host, int port) throws IOException {
        this.socket = new Socket(host, port);
//        System.out.println("MQ client address "+this.socket.getLocalAddress() + ": "+this.socket.getLocalPort());
//        System.out.println("remote MQ client address "+this.socket.getRemoteSocketAddress());
       /* try {
            Thread.sleep(1000);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }*/
        this.out = new ObjectOutputStream(socket.getOutputStream());
        this.in = new ObjectInputStream(socket.getInputStream());
    }

    /**
     * 发送消息（生产者调用）
     */
    public SendResult send(String key, String body) throws IOException {
       try{
           out.writeUTF("SEND");
           out.writeUTF(key);
           out.writeUTF(body);
           out.flush();

           String status = in.readUTF();
           int partition = in.readInt();
           long offset = in.readLong();  // ← 添加 offset 读取

//           System.out.println("[Producer] 收到响应: status=" + status + ", partition=" + partition + ", offset=" + offset);
           return new SendResult(status, partition);
       }catch (EOFException e) {
           System.err.println("[Producer] 服务端连接中断: " + e.getMessage());
           throw e;
       }

    }

  /**
     * 拉取消息（消费者调用）
     *//*
    public Message consume(int partition) throws IOException, ClassNotFoundException {
        out.writeUTF("CONSUME");
        out.writeInt(partition);
        out.flush();

        String status = in.readUTF();
        if ("EMPTY".equals(status)) {
            return null;
        }
        return (Message) in.readObject();
    }*/

    public Message consume(int partition, String consumerId) throws IOException, ClassNotFoundException {
//        System.out.println("[MQClient] 发送 CONSUME: partition=" + partition);
        out.writeUTF("CONSUME");
        out.writeInt(partition);
        out.writeUTF(consumerId);
        out.flush();

        String status = in.readUTF();
//        System.out.println("consume status is "+ status);
        if ("EMPTY".equals(status)) {
            return null;
        }
        Message msg = (Message) in.readObject();
//        System.out.println("[MQClient] CONSUME 收到消息: " + msg.getBody() + ", offset=" + msg.getOffset());
        return msg;
    }

    /**
     * 获取分区列表
     */
    @SuppressWarnings("unchecked")
    public List<Integer> getPartitions() throws IOException, ClassNotFoundException {
        out.writeUTF("GET_PARTITIONS");
        out.flush();
        return (List<Integer>) in.readObject();
    }

    @Override
    public void close() throws Exception {
        out.writeUTF("CLOSE");
        out.flush();
        socket.close();
    }

    public static class SendResult {
        public final String status;
        public final int partition;

        public SendResult(String status, int partition) {
            this.status = status;
            this.partition = partition;
        }
    }

    // MQClient.java 新增方法
    public void commitOffset(int partition, String consumerId, long offset) throws IOException {
        System.out.println("[MQClient] 发送 COMMIT_OFFSET: partition=" + partition + ", offset=" + offset);
        out.writeUTF("COMMIT_OFFSET");
        out.writeInt(partition);
        out.writeUTF(consumerId);
        out.writeLong(offset);
        out.flush();
//        in.readUTF();  // 读取 "OK"
        String response = in.readUTF();
        System.out.println("[MQClient] COMMIT_OFFSET 响应: " + response);
    }

    public long getOffset(int partition, String consumerId) throws IOException {
        out.writeUTF("GET_OFFSET");
        out.writeInt(partition);
        out.writeUTF(consumerId);
        out.flush();
        return in.readLong();
    }
}
