package com.garden.rocketmq.learn.samples.config.consumer;

import com.garden.rocketmq.learn.samples.config.condition.ScheduledConsumerCondition;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyContext;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.protocol.heartbeat.MessageModel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;

import java.util.List;

/**
 * 延时消费者配置类 用于配置延时消费者Bean
 * Created by Garden on 2021-01-21 17:28
 */
@Configuration
public class ScheduledConsumerConfig {

    public static final Logger LOGGER = LoggerFactory.getLogger(ScheduledConsumerConfig.class);

    @Value("${rocketmq.consumer.scheduled.groupName}")
    private String groupName;
    @Value("${rocketmq.consumer.scheduled.namesrvAdrr}")
    private String namesrvAddr;
    @Value("${rocketmq.consumer.scheduled.topics}")
    private String topics;
    @Value("${rocketmq.consumer.scheduled.consumeThreadMin}")
    private Integer consumeThreadMin;
    @Value("${rocketmq.consumer.scheduled.consumeThreadMax}")
    private Integer consumeThreadMax;
    @Value("${rocketmq.consumer.scheduled.consumeMessageBatchMaxSize}")
    private Integer consumeMessageBatchMaxSize;

    @Bean(name = "scheduledConsumer")
    @Conditional(ScheduledConsumerCondition.class)
    public DefaultMQPushConsumer scheduledConsumer() throws RuntimeException{

        //构建延时实时消费者，设置属性
        DefaultMQPushConsumer defaultMQPushConsumer = new DefaultMQPushConsumer(this.groupName);
        //设置NameServer的地址，Producer启动后通过NameServer获取目标Topic的路由信息
        defaultMQPushConsumer.setNamesrvAddr(this.namesrvAddr);
        //设置消息实时监听器，用于监听订阅消息，一般用于处理业务逻辑，常独立一个监听类实现
        defaultMQPushConsumer.setMessageListener(new MessageListenerConcurrently(){
            @Override
            public ConsumeConcurrentlyStatus consumeMessage(List<MessageExt> msgs, ConsumeConcurrentlyContext context) {
                //查看消费每个消息消费的时间与消息存储时间
                msgs.forEach(messageExt -> {
                    long consumerTimestamp = System.currentTimeMillis();
                    long storeTimestamp = messageExt.getStoreTimestamp();
                    System.out.println("消息messageId=" + messageExt.getMsgId()
                            + " 消费时间：" + consumerTimestamp + " 存储时间：" + storeTimestamp
                            + " 相差" + (consumerTimestamp - storeTimestamp) + "ms消费");
                });
                return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
            }
        });
        //设置最小线程数以及最大线程数（实时消费者每次消费消息都使用独立的线程）
        defaultMQPushConsumer.setConsumeThreadMin(this.consumeThreadMin);
        defaultMQPushConsumer.setConsumeThreadMax(this.consumeThreadMax);
        //设置一次消费消息的条数，默认为1条
        defaultMQPushConsumer.setConsumeMessageBatchMaxSize(this.consumeMessageBatchMaxSize);
        //设置消费方式：
        // 消息模型（广播或集群，默认为集群）；
        defaultMQPushConsumer.setMessageModel(MessageModel.CLUSTERING);
        // 消费起始位置，设置第一次启动时消费消费队列的队首位置（若非第一次启动，将按照上次消费的位置继续消费）
        defaultMQPushConsumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        try {
            //设置订阅主题
            defaultMQPushConsumer.subscribe(this.topics, "*");

            //启动实例
            defaultMQPushConsumer.start();
            LOGGER.info("scheduled consumer start success... groupName={},namesrvAdrr={},topics={}",this.groupName,this.namesrvAddr,this.topics);
        } catch (MQClientException e) {
            LOGGER.error("scheduled consumer start failed... errorMsg={}",e.getErrorMessage());
            throw new RuntimeException(e);
        }

        //返回Bean
        return defaultMQPushConsumer;
    }

}
