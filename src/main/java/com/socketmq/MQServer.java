package com.socketmq;



import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketAddress;
import java.util.*;
import java.util.concurrent.*;


/**
 * @author: Linda
 * @date: 2026/6/23 18:05
 * @description: Broker服务端 MQServer.java
 */
public class MQServer {
    // 分区队列：存储所有消息
    private static final Map<Integer, BlockingQueue<Message>> QUEUES = new ConcurrentHashMap<>();
    private static final int PARTITION_COUNT = 3;
    private static final int PORT = 8888;

    // 记录每个消费者的消费进度（简化版：只记录当前分区）
    private static final Map<Socket, Integer> consumerPartitions = new ConcurrentHashMap<>();

    static {
        for (int i = 0; i < PARTITION_COUNT; i++) {
            QUEUES.put(i, new LinkedBlockingQueue<>());
        }
        System.out.println("[Broker] 初始化完成，分区数: " + PARTITION_COUNT);
    }

    public static void main(String[] args) throws IOException {
        System.out.println("[Broker] 启动，监听端口 " + PORT);
        try (ServerSocket server = new ServerSocket(PORT)) {
            while (true) {
                Socket client = server.accept();
                System.out.println("[Broker] 新客户端连接: " + client.getRemoteSocketAddress());
                new Thread(() -> handleClient(client)).start();
            }
        }
    }

    private static void handleClient(Socket socket) {
        try (ObjectInputStream in = new ObjectInputStream(socket.getInputStream());
             ObjectOutputStream out = new ObjectOutputStream(socket.getOutputStream())) {

            while (true) {
                // 读取客户端请求
                String command = in.readUTF();

                if ("SEND".equals(command)) {
                    // 生产者发送消息
                    SocketAddress remoteSocketAddress = socket.getRemoteSocketAddress();

                    String key = in.readUTF();
                    String body = in.readUTF();
                    handleSend(key, body, out);

                } else if ("CONSUME".equals(command)) {
                    // 消费者拉取消息
                    int partition = in.readInt();
                    handleConsume(partition, out);

                } else if ("GET_PARTITIONS".equals(command)) {
                    // 获取分区列表
                    out.writeObject(new ArrayList<>(QUEUES.keySet()));
                    out.flush();

                } else if ("CLOSE".equals(command)) {
                    break;
                }
            }
        } catch (EOFException e) {
            System.out.println("[Broker] 客户端断开连接");
        } catch (Exception e) {
            System.err.println("[Broker] 处理请求异常: " + e.getMessage());
        }
    }

    private static void handleSend(String key, String body, ObjectOutputStream out) throws IOException {
        int partition = Math.abs(key.hashCode()) % PARTITION_COUNT;
        Message msg = new Message(key, body);
        msg.partition = partition;
        QUEUES.get(partition).offer(msg);

        System.out.println("[Broker] 收到消息: key=" + key + " → 分区" + partition);

        out.writeUTF("OK");
        out.writeInt(partition);
        out.flush();
    }

    private static void handleConsume(int partition, ObjectOutputStream out) throws IOException {
        Message msg = QUEUES.get(partition).poll();

        if (msg == null) {
            out.writeUTF("EMPTY");
        } else {
            out.writeUTF("MSG");
            out.writeObject(msg);
            System.out.println("[Broker] 分区" + partition + " 消息被消费: " + msg.body);
        }
        out.flush();
    }
}
