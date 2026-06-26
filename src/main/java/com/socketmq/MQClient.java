package com.socketmq;



import java.io.*;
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
        System.out.println("MQ client address "+this.socket.getLocalAddress() + ": "+this.socket.getLocalPort());
        System.out.println("remote MQ client address "+this.socket.getRemoteSocketAddress());
        this.out = new ObjectOutputStream(socket.getOutputStream());
        this.in = new ObjectInputStream(socket.getInputStream());
    }

    /**
     * 发送消息（生产者调用）
     */
    public SendResult send(String key, String body) throws IOException {
        out.writeUTF("SEND");
        out.writeUTF(key);
        out.writeUTF(body);
        out.flush();

        String status = in.readUTF();
        int partition = in.readInt();
        return new SendResult(status, partition);
    }

    /**
     * 拉取消息（消费者调用）
     */
    public Message consume(int partition) throws IOException, ClassNotFoundException {
        out.writeUTF("CONSUME");
        out.writeInt(partition);
        out.flush();

        String status = in.readUTF();
        if ("EMPTY".equals(status)) {
            return null;
        }
        return (Message) in.readObject();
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
}
