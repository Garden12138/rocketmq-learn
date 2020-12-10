package com.garden.rocketmq.learn.samples.test;

import org.apache.rocketmq.client.exception.MQBrokerException;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.remoting.common.RemotingHelper;
import org.apache.rocketmq.remoting.exception.RemotingException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.io.UnsupportedEncodingException;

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
     * @return 单向生产者向普通消费者发送消息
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

}
