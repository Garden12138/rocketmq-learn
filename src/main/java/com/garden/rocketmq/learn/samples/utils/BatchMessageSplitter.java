package com.garden.rocketmq.learn.samples.utils;

import org.apache.rocketmq.common.message.Message;

import java.util.Iterator;
import java.util.List;
import java.util.Map;

/** 批量消息分割器
 * Created by Garden on 2020-12-10 16:30
 */
public class BatchMessageSplitter implements Iterator<List<Message>> {

    //批量消息大小最大值
    private final int SIZE_LIMIT = 1024 * 1024 * 4;
    //待发送的批量消息
    private final List<Message> messages;
    //当前消息下标
    private int currIndex;
    //消息分割器构造器，初始化待发送的批量消息以及当前消息下标
    public BatchMessageSplitter(List<Message> messages) {
        this.messages = messages;
        this.currIndex = 0;
    }
    //判断批量消息是否存在下一个批量消息
    @Override public boolean hasNext() {
        return currIndex < messages.size();
    }
    //获取下一个批量消息
    @Override public List<Message> next() {
        int startIndex = getStartIndex();
        int nextIndex = startIndex;
        int totalSize = 0;
        for (; nextIndex < messages.size(); nextIndex++) {
            Message message = messages.get(nextIndex);
            int tmpSize = calcMessageSize(message);
            if (tmpSize + totalSize > SIZE_LIMIT) {
                break;
            } else {
                totalSize += tmpSize;
            }
        }
        List<Message> subList = messages.subList(startIndex, nextIndex);
        currIndex = nextIndex;
        return subList;
    }
    //获取批量消息开始下标
    private int getStartIndex() {
        return currIndex;
    }
    //计算消息大小
    private int calcMessageSize(Message message) {
        int tmpSize = message.getTopic().length() + message.getBody().length;
        Map<String, String> properties = message.getProperties();
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            tmpSize += entry.getKey().length() + entry.getValue().length();
        }
        tmpSize = tmpSize + 20; // 增加⽇日志的开销20字节
        return tmpSize;
    }

}
