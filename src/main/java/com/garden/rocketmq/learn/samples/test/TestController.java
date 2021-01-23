package com.garden.rocketmq.learn.samples.test;

import com.garden.rocketmq.learn.demo.producer.BatchProducer;
import com.garden.rocketmq.learn.samples.message.Order;
import com.garden.rocketmq.learn.samples.utils.BatchMessageSplitter;
import com.garden.rocketmq.learn.samples.utils.OrderFactory;
import org.apache.rocketmq.client.exception.MQBrokerException;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.MessageQueueSelector;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.remoting.common.RemotingHelper;
import org.apache.rocketmq.remoting.exception.RemotingException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.io.UnsupportedEncodingException;
import java.util.ArrayList;
import java.util.List;

/**
 * 测试控制器 用于测试生产者的消息发送以及对应消费者的消息消费
 * PS: 每个测试方法都是调用样例
 * Created by Garden on 2020-09-20 14:51
 */
@RequestMapping("/test")
@RestController
public class TestController {

    public static final Logger LOGGER = LoggerFactory.getLogger(TestController.class);

    @Autowired
    private DefaultMQProducer syncProducer;

    @Autowired
    private DefaultMQProducer asyncProducer;

    @Autowired
    private DefaultMQProducer onewayProducer;

    @Autowired
    private DefaultMQProducer batchProducer;

    @Autowired
    private DefaultMQProducer orderProducer;

    @Autowired
    private DefaultMQProducer filterProducer;

    @Autowired
    private DefaultMQProducer scheduledProducer;

    @Autowired
    private DefaultMQProducer transactionProducer;


    /**
     * 同步生产者向普通消费者发送消息
     * @return
     * @throws UnsupportedEncodingException
     * @throws InterruptedException
     * @throws RemotingException
     * @throws MQClientException
     * @throws MQBrokerException
     */
    @GetMapping("/syncProducer/normalConsumer")
    public String testSyncProducerAndNormalConsumer() throws UnsupportedEncodingException, InterruptedException
            , RemotingException, MQClientException, MQBrokerException {
        for (int i = 0; i < 15; i++){
            //创建消息，指定主题Topic，标签Tag，业务标识Key，消息体MsgBody [Tag可用于消息过滤，Key可用于消息查询]
            Message msg = new Message("test_topic","sync_producer_tag"
                    ,"sync_producer_key." + i, ("SyncProducer Msg." + i).getBytes(RemotingHelper.DEFAULT_CHARSET));
            //发送消息至Broker
            SendResult sendResult = syncProducer.send(msg);
            //通过发送结果查看是否发送成功
            LOGGER.info("testSyncProducerAndNormalConsumer... sendResult={}", sendResult);
        }
        return "SUCCESS";
    }

    /**
     * 异步生产者向普通消费者发送消息
     * @return
     * @throws UnsupportedEncodingException
     * @throws RemotingException
     * @throws MQClientException
     * @throws InterruptedException
     */
    @GetMapping("/asyncProducer/normalConsumer")
    public String testAsyncProducerAndNormalConsumer() throws UnsupportedEncodingException, RemotingException, MQClientException, InterruptedException {
        //发送消息
        for (int i = 0; i < 15; i++) {
            final int index = i;
            //创建消息，指定主题Topic，标签Tag，业务标识Key，消息体MsgBody [Tag可用于消息过滤，Key可用于消息查询]
            Message msg = new Message("test_topic", "async_producer_tag"
                    , "async_producer_key." + i, ("AsyncProducer Msg." + i).getBytes(RemotingHelper.DEFAULT_CHARSET));
            //声明SendCallback接收异步返回结果的回调方法[producer使用线程池处理回调方法onSuccess或onException]
            asyncProducer.send(msg, new SendCallback() {
                @Override
                public void onSuccess(SendResult sendResult) {
                    System.out.printf("%-10d OK %s %n", index,
                            sendResult.getMsgId());
                }
                @Override
                public void onException(Throwable e) {
                    System.out.printf("%-10d Exception %s %n", index, e);
                    e.printStackTrace();
                }
            });
        }
        return "SUCCESS";
    }

    /**
     *
     * 单向生产者向普通消费者发送消息
     * @return
     * @throws UnsupportedEncodingException
     * @throws RemotingException
     * @throws MQClientException
     * @throws InterruptedException
     */
    @GetMapping("/onewayProducer/normalConsumer")
    public String testOnewayProducerAndNormalConsumer() throws UnsupportedEncodingException, RemotingException, MQClientException, InterruptedException {
        //发送消息
        for (int i = 0; i < 15; i++){
            //创建消息，指定主题Topic，标签Tag，业务标识Key，消息体MsgBody [Tag可用于消息过滤，Key可用于消息查询]
            Message message = new Message("test_topic","oneway_producer_tag","oneway_producer_key." + i,("OnewayProducer Msg." + i).getBytes(RemotingHelper.DEFAULT_CHARSET));
            onewayProducer.sendOneway(message);
        }
        return "SUCCESS";
    }

    /**
     * 批量生产者向普通消费者发送消息
     * @return
     * @throws UnsupportedEncodingException
     * @throws InterruptedException
     * @throws RemotingException
     * @throws MQClientException
     * @throws MQBrokerException
     */
    @GetMapping("/batchProducer/normalConsumer")
    public String testBatchProducerAndNormalConsumer() throws UnsupportedEncodingException, InterruptedException, RemotingException, MQClientException, MQBrokerException {
        //发送消息
        //已知批量消息大小不超过4m
        List<Message> lessThan4mMsgList = new ArrayList<>();
        lessThan4mMsgList.add(new Message("test_topic","batch_producer_tag","batch_producer_key.1"
                ,"BatchProducer Msg.1".getBytes(RemotingHelper.DEFAULT_CHARSET)));
        lessThan4mMsgList.add(new Message("test_topic","batch_producer_tag","batch_producer_key.2"
                ,"BatchProducer Msg.2".getBytes(RemotingHelper.DEFAULT_CHARSET)));
        lessThan4mMsgList.add(new Message("test_topic","batch_producer_tag","batch_producer_key.3"
                ,"BatchProducer Msg.3".getBytes(RemotingHelper.DEFAULT_CHARSET)));
        SendResult lessThan4mMsgListSendResult = batchProducer.send(lessThan4mMsgList);
        LOGGER.info("testBatchProducerAndNormalConsumer... lessThan4mMsgListSendResult={}", lessThan4mMsgListSendResult);
        //未知批量消息大小是否超过4m
        List<Message> greaterThan4mMsgList = new ArrayList<>();
        greaterThan4mMsgList.add(new Message("test_topic","batch_producer_tag","batch_producer_key.4"
                ,"BatchProducer Msg.4".getBytes(RemotingHelper.DEFAULT_CHARSET)));
        greaterThan4mMsgList.add(new Message("test_topic","batch_producer_tag","batch_producer_key.5"
                ,"BatchProducer Msg.5".getBytes(RemotingHelper.DEFAULT_CHARSET)));
        greaterThan4mMsgList.add(new Message("test_topic","batch_producer_tag","batch_producer_key.6"
                ,"BatchProducer Msg.6".getBytes(RemotingHelper.DEFAULT_CHARSET)));
        greaterThan4mMsgList.add(new Message("test_topic","batch_producer_tag","batch_producer_key.7"
                ,"BatchProducer Msg.7".getBytes(RemotingHelper.DEFAULT_CHARSET)));
        greaterThan4mMsgList.add(new Message("test_topic","batch_producer_tag","batch_producer_key.8"
                ,"BatchProducer Msg.8".getBytes(RemotingHelper.DEFAULT_CHARSET)));
        greaterThan4mMsgList.add(new Message("test_topic","batch_producer_tag","batch_producer_key.9"
                ,"BatchProducer Msg.9".getBytes(RemotingHelper.DEFAULT_CHARSET)));
        //自定义消息分割器，使用消息分割器发送批量消息，保证批量消息大小不超过4m
        BatchMessageSplitter batchMessageSplitter = new BatchMessageSplitter(greaterThan4mMsgList);
        while (batchMessageSplitter.hasNext()) {
            List<Message> messages = batchMessageSplitter.next();
            SendResult greaterThan4mMsgListSendResult = batchProducer.send(messages);
            LOGGER.info("testBatchProducerAndNormalConsumer... greaterThan4mMsgListSendResult={}", greaterThan4mMsgListSendResult);
        }
        return "SUCCESS";
    }


    /**
     * 顺序生产者向顺序消费者发送消息
     * @return
     * @throws UnsupportedEncodingException
     * @throws InterruptedException
     * @throws RemotingException
     * @throws MQClientException
     * @throws MQBrokerException
     */
    @GetMapping("/orderProducer/orderConsumer")
    public String testOrderProducerAndOrderConsumer() throws UnsupportedEncodingException, InterruptedException, RemotingException, MQClientException, MQBrokerException {
        //发送消息【模拟有序订单消息场景】
        //构建订单消息列表
        List<Order> orderList = OrderFactory.buildTestOrders();
        for (int i = 0; i < orderList.size(); i++) {
            //创建消息，指定主题Topic，标签Tag，业务标识Key，消息体MsgBody [Tag可用于消息过滤，Key可用于消息查询]
            Message message = new Message("test_topic","order_producer_tag"
                    ,"order_producer_key." + orderList.get(i).getId()
                    ,("OrderProducer Msg." + orderList.get(i).toString()).getBytes(RemotingHelper.DEFAULT_CHARSET));
            SendResult sendResult = orderProducer.send(message, new MessageQueueSelector() {
                //设置消息队列选择策略
                @Override
                public MessageQueue select(List<MessageQueue> list, Message message, Object o) {
                    //根据订单id选择消息队列
                    Long orderId = (Long) o;
                    long index = orderId % list.size();
                    return list.get((int)index);
                }
            },orderList.get(i).getId());
            LOGGER.info("testOrderProducerAndNormalConsumer... sendResult={}，order={}", sendResult,orderList.get(i).toString());
        }
        return "SUCCESS";
    }

    /**
     * 过滤生产者向过滤消费者发送消息
     * @return
     * @throws UnsupportedEncodingException
     * @throws InterruptedException
     * @throws RemotingException
     * @throws MQClientException
     * @throws MQBrokerException
     */
    @GetMapping("/filterProducer/filterConsumer")
    public String testFilterProducerAndFilterConsumer() throws UnsupportedEncodingException, InterruptedException, RemotingException, MQClientException, MQBrokerException {
        //发送含tag消息
        //tag_a
        for (int i = 0; i < 5; i++){
            //创建消息，指定主题Topic，标签Tag，业务标识Key，消息体MsgBody [Tag可用于消息过滤，Key可用于消息查询]
            Message msg = new Message("test_topic","filter_producer_tag_a"
                    ,"filter_producer_key_a." + i, ("FilterProducer Msg a." + i).getBytes(RemotingHelper.DEFAULT_CHARSET));
            //发送消息至Broker
            SendResult sendResult = filterProducer.send(msg);
            //通过发送结果查看是否发送成功
            LOGGER.info("{}",sendResult);
        }
        //tag_b
        for (int i = 0; i < 5; i++){
            //创建消息，指定主题Topic，标签Tag，业务标识Key，消息体MsgBody [Tag可用于消息过滤，Key可用于消息查询]
            Message msg = new Message("test_topic","filter_producer_tag_b"
                    ,"filter_producer_key_b." + i, ("FilterProducer Msg b." + i).getBytes(RemotingHelper.DEFAULT_CHARSET));
            //发送消息至Broker
            SendResult sendResult = filterProducer.send(msg);
            //通过发送结果查看是否发送成功
            LOGGER.info("{}",sendResult);
        }

        //发送含消息属性消息
        //property = 1
        //创建消息，指定主题Topic，标签Tag，业务标识Key，消息体MsgBody [Tag可用于消息过滤，Key可用于消息查询]
        Message msg1 = new Message("test_topic","filter_producer_tag"
                ,"filter_producer_key." + 1, ("FilterProducer Msg " + 1).getBytes(RemotingHelper.DEFAULT_CHARSET));
        //设置消息属性
        msg1.putUserProperty("property","1");
        //发送消息至Broker
        SendResult sendResult1 = filterProducer.send(msg1);
        //通过发送结果查看是否发送成功
        LOGGER.info("{}",sendResult1);
        //property = 2
        //创建消息，指定主题Topic，标签Tag，业务标识Key，消息体MsgBody [Tag可用于消息过滤，Key可用于消息查询]
        Message msg2 = new Message("test_topic","filter_producer_tag"
                ,"filter_producer_key." + 2, ("FilterProducer Msg " + 2).getBytes(RemotingHelper.DEFAULT_CHARSET));
        //设置消息属性
        msg2.putUserProperty("property","2");
        //发送消息至Broker
        SendResult sendResult2 = filterProducer.send(msg2);
        //通过发送结果查看是否发送成功
        LOGGER.info("{}",sendResult2);
        return "SUCCESS";
    }

    /**
     * 延时生产者向延时消费者发送消息
     * @return
     * @throws UnsupportedEncodingException
     * @throws RemotingException
     * @throws MQClientException
     * @throws InterruptedException
     */
    @GetMapping("/scheduledProducer/scheduledConsumer")
    public String testScheduledProducerAndScheduledConsumer() throws UnsupportedEncodingException, RemotingException, MQClientException, InterruptedException, MQBrokerException {
        //发送消息
        int totalMessagesToSend = 10;
        for (int i = 0; i < totalMessagesToSend; i++) {
            //创建消息，指定主题Topic，标签Tag，业务标识Key，消息体MsgBody [Tag可用于消息过滤，Key可用于消息查询]
            Message message = new Message("test_topic"
                    ,"scheduled_message_producer_tag"
                    ,"scheduled_message_producer_key." + i
                    ,("Scheduled Msg." + i).getBytes(RemotingHelper.DEFAULT_CHARSET));
            //设置消息延时等级[延时时间指的消息发送时间与消息存储时间的间隔] 3 -> 10s
            message.setDelayTimeLevel(3);
            //发送
            SendResult sendResult = scheduledProducer.send(message);
            //通过发送结果查看是否发送成功
            LOGGER.info("{}，{}",System.currentTimeMillis(),sendResult);
        }
        return "SUCCESS";
    }

    /**
     * 事务生产者向普通消费者发送消息
     * @return
     * @throws UnsupportedEncodingException
     * @throws MQClientException
     */
    @GetMapping("/testTransactionProducer/normalConsumer")
    public String testTransactionProducerAndNormalConsumer() throws UnsupportedEncodingException, MQClientException {
        //发送消息
        for (int i = 0; i < 10; i++){
            //创建消息，指定主题Topic，标签Tag，业务标识Key，消息体MsgBody [Tag可用于消息过滤，Key可用于消息查询]
            Message msg = new Message("test_topic","transaction_producer_tag"
                    ,"transaction_producer_key." + i, ("TransactionProducer Msg." + i).getBytes(RemotingHelper.DEFAULT_CHARSET));
            //发送消息至Broker
            SendResult sendResult = transactionProducer.sendMessageInTransaction(msg,null);
            //通过发送结果查看是否发送成功
            LOGGER.info("{}，{}",System.currentTimeMillis(),sendResult);
        }
        return "SUCCESS";
    }

}
