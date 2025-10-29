package com.example.publishsubscribemq.mqserver.datacenter;

import com.example.publishsubscribemq.common.exception.MqException;
import com.example.publishsubscribemq.common.tools.BinaryTool;
import com.example.publishsubscribemq.mqserver.core.MSGQueue;
import com.example.publishsubscribemq.mqserver.core.Message;

import java.io.*;
import java.util.LinkedList;
import java.util.Scanner;

/**
 * 文件的存储是保存在硬盘上，文件的存储需要依附消息队列，
 * 创建消息队列目录，每个目录中有两个文件，一个是经过二进制序列化的消息正文的文件，
 * 一个是用于统计消息数量的文件（统计总的消息数量和有效的消息数量）
 */
public class FileMessageManagement {
    //统计消息的具体实现--统计总的数量和有效的消息数量
    public static class Stat {
        public int totalCount;
        public int validCount;
    }

    //根据消息队列名获取队列目录
    private String getQueueDir(String queueName) {
        return "./data/" + queueName;
    }

    //获取目录下的正文信息
    private String getQueueDataPath(String queueName) {
        return getQueueDir(queueName) + "/queue_data.txt";
    }

    //获取目录下的统计信息
    private String getQueueStatPath(String queueName) {
        return getQueueDir(queueName) + "/queue_stat.txt";
    }

    private String getQueueNewDataPath(String queueName) {
        return getQueueDir(queueName) + "/queue_new_data.txt";
    }

    public void init() {
        //初始化工作--目前没有，后续需要再进行补充
    }

    //写Stat参数--stat.txt中存储的为文本文件
    private void writeStat(String queueName, Stat stat) {
        //使用 FileOutputStream 打开文件
        //使用 printWriter 来写文件
        File file = new File(getQueueStatPath(queueName)); //目的文件
        try (OutputStream fileOutputStream = new FileOutputStream(file)) {//file是用来向文件操作的
            PrintWriter printWriter = new PrintWriter(fileOutputStream);
            printWriter.write(stat.totalCount + "\t" + stat.validCount);//固定的写统计文本，用 \t 分隔
            printWriter.flush();
        } catch (IOException e) {
            e.printStackTrace();
        }


    }

    //读Stat参数--从stat.txt文件中读
    private Stat readStat(String queueName) {
        File file = new File(getQueueStatPath(queueName));
        Stat stat = new Stat();
        try (InputStream inputStream = new FileInputStream(file)) {//InputStream打开文件夹，参数表示打开的目的文件夹
            Scanner scanner = new Scanner(inputStream);
            stat.totalCount = scanner.nextInt();//中间使用了 \t tab键分隔，所以说使用了 nextInt()
            stat.validCount = scanner.nextInt();
            return stat;
        } catch (IOException e) {
            e.printStackTrace();
        }
        return null;
    }

    //创建队列目录以及子文件
    public void createQueue(String queueName) throws IOException {
        File file = new File(getQueueDir(queueName));
        if (!file.exists()) {
            //文件不存在进行创建
            boolean ok = file.mkdirs();
            if (!ok) {
                System.out.println("[FileMessageManagement:createQueue] createQueue:" + queueName + "目录创建失败！");
            }
            //抛出自定义异常--自定义异常需要继承RuntimeException
            //throw new FileException(FileErrorCode.FILE_IS_EMPTY);//接口中的属性为 public static final 修饰，所以说可以直接通过接口名进行调用
        }
        File dataFile = new File(getQueueDataPath(queueName));
        if (!dataFile.exists()) {
            //如果文件不存在进行创建
            boolean ok = dataFile.createNewFile();
            if (ok)
                System.out.println("[FileMessageManagement:createQueue] createQueue:" + dataFile.getName() + " 文件创建成功！");
            else
                System.out.println("[FileMessageManagement:createQueue] createQueue:" + dataFile.getName() + " 文件创建失败！");
        }
        File statFile = new File(getQueueStatPath(queueName));
        if (!statFile.exists()) {
            boolean ok = statFile.createNewFile();
            if (ok)
                System.out.println("[FileMessageManagement:createQueue] createQueue:" + statFile.getName() + " 文件创建成功！");
            else
                System.out.println("[FileMessageManagement:createQueue] createQueue:" + statFile.getName() + " 文件创建失败！");
        }
        //在创建时别忘记初始化 Stat ,初始默认总数和有效数均为 0
        Stat stat = new Stat();
        stat.validCount = 0;
        stat.totalCount = 0;
        writeStat(queueName, stat);
    }

    //删除队列目录以及子文件--删除目录前要确保文件夹内的子文件为空
    public void deleteQueue(String queueName) {
        File file = new File(getQueueDir(queueName));
        if (file.exists() && file.isDirectory()) {
            //文件存在并且文件为目录
            File dataFile = new File(getQueueDataPath(queueName));
            if (dataFile.exists() && dataFile.isFile()) {
                boolean ok = dataFile.delete();
                if (ok)
                    System.out.println("[FileMessageManagement:deleteQueue] deleteQueue:" + dataFile.getName() + " 文件删除成功！");
                else
                    System.out.println("[FileMessageManagement:deleteQueue] deleteQueue:" + dataFile.getName() + " 文件删除失败！");
            }
            File statFile = new File(getQueueStatPath(queueName));
            if (statFile.exists() && statFile.isFile()) {
                boolean ok = statFile.delete();
                if (ok)
                    System.out.println("[FileMessageManagement:deleteQueue] deleteQueue:" + statFile.getName() + " 文件删除成功！");
                else
                    System.out.println("[FileMessageManagement:deleteQueue] deleteQueue:" + statFile.getName() + " 文件删除失败！");
            }
        }
        boolean ok = file.delete();
        if (!ok) System.out.println("[FileMessageManagement:deleteQueue] deleteQueue:" + queueName + "目录删除失败！");
    }

    //检查目录和文件是否存在
    public boolean checkFileExits(String queueName) {
        File file = new File(getQueueDir(queueName));
        if (!file.exists()) {
            System.out.println("[FileMessageManagement:checkFileExits] checkFileExits:" + queueName + "文件不存在，文件路径" + file.getAbsolutePath());
            return false;
        }
        File dataFile = new File(getQueueDataPath(queueName));
        if (!dataFile.exists()) {
            System.out.println("[FileMessageManagement:checkFileExits] checkFileExits:" + dataFile.getName() + "文件不存在，文件路径" + dataFile.getAbsolutePath());
            return false;
        }
        File statFile = new File(getQueueStatPath(queueName));
        if (!statFile.exists()) {
            System.out.println("[FileMessageManagement:checkFileExits] checkFileExits:" + statFile.getName() + "文件不存在，文件路径" + statFile.getAbsolutePath());
            return false;
        }
        return true;
    }

    /**
     * 生产者生产消息
     *
     * @param queue   消息需要放入的队列
     * @param message 消息的正文
     */
    //插入消息
    public void sendMessage(MSGQueue queue, Message message) throws IOException {
        File file = new File(getQueueDir(queue.getName()));
        if (!checkFileExits(queue.getName())) {
            throw new MqException("[FileMessageManagement:sendMessage] sendMessage:" + queue.getName() + "文件信息不存在");
        }
        //目录存在
        //消息序列化
        byte[] msgData = BinaryTool.messageSerializable(message);//因为这个方法的返回值有一个设置是为 null
        if (msgData == null || msgData.length == 0) return;
        synchronized (queue) {
            //写入消息进 queueName_data.txt
            //先写长度
            File dataFile = new File(getQueueDataPath(queue.getName()));
            //这里表示在文件内容存储在硬盘上的位置
            message.setOffsetBeg(dataFile.length() + 4);
            message.setOffsetEnd(dataFile.length() + 4 + msgData.length);
            //使用 FileOutputStream 类写数据时，默认是覆盖，当传入的第二个参数为 true 时，表示再之前的数据基础上往后进行追加
            try (OutputStream outputStream = new FileOutputStream(dataFile, true)) {
                try (DataOutputStream dataOutputStream = new DataOutputStream(outputStream)) {//当需要读取或写入基本类型时写
                    dataOutputStream.writeInt(msgData.length); //存储中先存储消息长度
                    dataOutputStream.write(msgData); //存储消息正文
                    System.out.println(message.getOffsetEnd() - message.getOffsetBeg());
                    System.out.println(msgData.length);
                }
            }
            //存储完之后需要更新数量
            Stat stat = readStat(queue.getName());
            stat.totalCount += 1;
            stat.validCount += 1;
            //应该声明是那个队列下的stat文件
            writeStat(queue.getName(), stat);
        }
    }

    /**
     * 消费者消费消息
     *
     * @param queue   被消费的队列
     * @param message 被消费的消息
     */
    public void consumeMessage(MSGQueue queue, Message message) throws IOException, ClassNotFoundException {
        //打开被消费的文件
        File file = new File(getQueueDataPath(queue.getName()));
        if (!file.exists()) {
            throw new MqException("文件信息不存在");
        }
        synchronized (queue) {
            //从 data.txt 中获取数据
            try (RandomAccessFile randomAccessFile = new RandomAccessFile(file, "rw")) {//对文件进行随机读写时使用的
                System.out.println(message.getOffsetEnd());
                System.out.println(message.getOffsetBeg());
                byte[] data = new byte[(int) (message.getOffsetEnd() - message.getOffsetBeg())];
                randomAccessFile.seek(message.getOffsetBeg());
                randomAccessFile.read(data);
                //反序列化
                Message deMessage = (Message) BinaryTool.messageDeserialization(data);
                //将valid置为无效
                deMessage.setIsValid((byte) 0x0);
                //将反序列化后的数据重新序列化
                byte[] dataBytes = BinaryTool.messageSerializable(deMessage);
                //固定光标位置--光标的位置会随着读写操作而发生变化
                randomAccessFile.seek(message.getOffsetBeg());
                //将修改完后的数据重新写入硬盘
                randomAccessFile.write(dataBytes);
            }
            //修改 stat.txt 中的数据信息
            Stat stat = readStat(queue.getName());
            stat.validCount -= 1;
            writeStat(queue.getName(), stat);
        }
    }

    /**
     * 从队列中获取所有的消息数据，该方法调用于程序刚重启时，防止内存中消息丢失
     *
     * @param queueName 队列名
     * @return 所有的消息数量
     */
    public LinkedList<Message> getAllMessageFromQueue(String queueName) throws IOException, ClassNotFoundException {
        File file = new File(getQueueDataPath(queueName));
        if (!file.exists()) {
            throw new MqException("文件信息不存在");
        }
        long currentOffset = 0;
        LinkedList<Message> messages = new LinkedList<>();
        try (InputStream inputStream = new FileInputStream(file)) {
            try (DataInputStream dataInputStream = new DataInputStream(inputStream)) {//下面读取了长度
                while (true) {
                    //读出数据的长度
                    int dataLength = dataInputStream.readInt();
                    //根据数据的长度获取硬盘上的资源
                    byte[] singleMessage = new byte[dataLength];
                    //读取数据
                    int read = dataInputStream.read(singleMessage);
                    if (read != dataLength) {
                        throw new MqException("文件数据信息错误");
                    }
                    //反序列化读出的数据
                    Message message = (Message) BinaryTool.messageDeserialization(singleMessage);
                    if (message.getIsValid() == 0x0) {
                        //这说明是无效数据
                        currentOffset += (4 + dataLength);
                        continue;
                    }
                    //设置消息在硬盘中的位置
                    message.setOffsetBeg(currentOffset + 4);
                    message.setOffsetEnd(currentOffset + 4 + dataLength);
                    messages.add(message);
                    //修改currentOffset
                    currentOffset += (4 + dataLength);
                }

            }
        } catch (EOFException e) {
            System.out.println("[FileMessageManagement:getAllMessageFromQueue] 当前文件数据读取完毕");
        }
        return messages;
    }

    /**
     * 判断是否达到gc的条件
     *
     * @param queueName
     * @return
     */
    public boolean checkGC(String queueName) {
        Stat stat = readStat(queueName);
        return stat.totalCount > 3 &&
                (double) stat.validCount / (double) stat.totalCount < 0.5;
    }

    /**
     * 执行gc操作
     *
     * @param queue 要操作的队列对象
     */
    public void GC(MSGQueue queue) throws IOException, ClassNotFoundException, InterruptedException {

        synchronized (queue) {
            //像gc这种比较耗时的操作，在操作前可以先统计一下时间
            long gcBeg = System.currentTimeMillis();
            //检查是否满足gc条件
            if (!checkGC(queue.getName())) {
                System.out.println("[FileMessageManagement:GC] GC:不满足gc条件,queueName:" + queue.getName());
                return;
            }
            //满足gc条件
            //创建新的文件
            File newFile = new File(getQueueNewDataPath(queue.getName()));
            if (newFile.exists()) {
                System.out.println("[FileMessageManagement:GC] GC:新创建文件已存在");
                throw new MqException("文件信息已存在");
            }
            //新文件不存在时创建文件
            boolean ok = newFile.createNewFile();
            if (!ok) System.out.println("[FileMessageManagement:GC] 新文件创建失败！");
            //获取旧文件的所有有效消息
            LinkedList<Message> messages = getAllMessageFromQueue(queue.getName());
            try (OutputStream outputStream = new FileOutputStream(newFile)) {
                try (DataOutputStream dataOutputStream = new DataOutputStream(outputStream)) {
                    for (Message message : messages) {
                        //将文件序列化
                        byte[] data = BinaryTool.messageSerializable(message);
                        //先写消息的长度
                        dataOutputStream.writeInt(data.length);
                        //写消息的正文
                        dataOutputStream.write(data);
                    }
                }
            }
            //重命名
            File oldFile = new File(getQueueDataPath(queue.getName()));
            boolean delete = oldFile.delete();
            if (!delete) System.out.println("[FileMessageManagement:GC] 旧文件删除成功！");
            ok = newFile.renameTo(oldFile);
            if (!ok) System.out.println("[FileMessageManagement:GC] 文件重命名失败！");
            //修改统计文件
            Stat stat = readStat(queue.getName());
            stat.totalCount = messages.size();
            stat.validCount = messages.size();
            writeStat(queue.getName(), stat);

            //统计结束时间
            long gcEnd = System.currentTimeMillis();
            System.out.println("[FileMessageManagement:GC] gc耗时：" + (gcEnd - gcBeg) + "ms");
        }


    }


}
