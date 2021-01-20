package com.garden.rocketmq.learn.samples.config.consumer;

import com.garden.rocketmq.learn.samples.config.condition.OrderConsumerCondition;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.*;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.protocol.heartbeat.MessageModel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;

import java.util.List;

/**
 * 顺序消费者配置类 用于配置顺序消费者Bean
 * Created by Garden on 2021-01-20 15:49
 */
@Configuration
public class OrderConsumerConfig {

    public static final Logger LOGGER = LoggerFactory.getLogger(NormalConsumerConfig.class);

    @Value("${rocketmq.consumer.order.groupName}")
    private String groupName;
    @Value("${rocketmq.consumer.order.namesrvAdrr}")
    private String namesrvAddr;
    @Value("${rocketmq.consumer.order.topics}")
    private String topics;
    @Value("${rocketmq.consumer.order.consumeThreadMin}")
    private Integer consumeThreadMin;
    @Value("${rocketmq.consumer.order.consumeThreadMax}")
    private Integer consumeThreadMax;
    @Value("${rocketmq.consumer.order.consumeMessageBatchMaxSize}")
    private Integer consumeMessageBatchMaxSize;

    @Bean(name = "orderConsumer")
    @Conditional(OrderConsumerCondition.class)
    public DefaultMQPushConsumer orderConsumer() throws RuntimeException{

        //构建顺序实时消费者，设置属性
        DefaultMQPushConsumer defaultMQPushConsumer = new DefaultMQPushConsumer(this.groupName);
        //设置NameServer的地址，Producer启动后通过NameServer获取目标Topic的路由信息
        defaultMQPushConsumer.setNamesrvAddr(this.namesrvAddr);
        //设置消息实时监听器，用于监听订阅消息，一般用于处理业务逻辑，常独立一个监听类实现
        defaultMQPushConsumer.setMessageListener(new MessageListenerOrderly(){
            @Override
            public ConsumeOrderlyStatus consumeMessage(List<MessageExt> list, ConsumeOrderlyContext consumeOrderlyContext) {
                consumeOrderlyContext.setAutoCommit(true);
                //处理消息
                for (MessageExt messageExt : list){
                    // 每个队列由唯一线程消费，每个队列（分区）是有序的
                    System.out.println("consumeThread=" + Thread.currentThread().getName()
                            + "queueId=" + messageExt.getQueueId() + ", content:" + new String(messageExt.getBody()));
                    //业务逻辑
                    //...
                }
                // 标记该消息已经被成功消费
                return ConsumeOrderlyStatus.SUCCESS;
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
            //设置订阅主题以及对应Tags
            defaultMQPushConsumer.subscribe(this.topics,"*");

            //启动实例
            defaultMQPushConsumer.start();
            LOGGER.info("order consumer start success... groupName={},namesrvAdrr={},topics={}",this.groupName,this.namesrvAddr,this.topics);
        } catch (MQClientException e) {
            LOGGER.error("order consumer start failed... errorMsg={}",e.getErrorMessage());
            throw new RuntimeException(e);
        }

        //返回Bean
        return defaultMQPushConsumer;
    }

}
