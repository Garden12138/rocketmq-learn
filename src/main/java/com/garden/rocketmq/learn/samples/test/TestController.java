package com.garden.rocketmq.learn.samples.test;

import org.apache.rocketmq.client.exception.MQBrokerException;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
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

}
