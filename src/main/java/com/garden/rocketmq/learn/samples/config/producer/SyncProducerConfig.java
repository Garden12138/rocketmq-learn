package com.garden.rocketmq.learn.samples.config.producer;

import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * 同步生产者配置类 用于配置同步生产者Bean
 * Created by Garden on 2020-09-17 21:56
 */
@Configuration
public class SyncProducerConfig {

    public static final Logger LOGGER = LoggerFactory.getLogger(SyncProducerConfig.class);

    @Value("${rocketmq.producer.sync.groupName}")
    private String groupName;
    @Value("${rocketmq.producer.sync.namesrvAdrr}")
    private String namesrvAddr;
    @Value("${rocketmq.producer.sync.maxMessageSize}")
    private Integer maxMessageSize;
    @Value("${rocketmq.producer.sync.sendMsgTimeout}")
    private Integer sendMsgTimeout;
    @Value("${rocketmq.producer.sync.retryTimesWhenSendFailed}")
    private Integer retryTimesWhenSendFailed;

    @Bean(name = "syncProducer")
    @ConditionalOnMissingBean
    public DefaultMQProducer syncProducer() throws RuntimeException{

        //构建同步生产者对象，设置属性
        DefaultMQProducer defaultMQProducer = new DefaultMQProducer(this.groupName);
          //设置NameServer的地址，Producer启动后通过NameServer获取目标Topic的路由信息
        defaultMQProducer.setNamesrvAddr(this.namesrvAddr);
          //设置消息最大限度，默认为4m
        defaultMQProducer.setMaxMessageSize(this.maxMessageSize);
          //设置消息超时时间，默认为3s
        defaultMQProducer.setSendMsgTimeout(this.sendMsgTimeout);
          //设置消息发送失败重试次数，默认为2次
        defaultMQProducer.setRetryTimesWhenSendFailed(this.retryTimesWhenSendFailed);

        //启动实例
        try {
            defaultMQProducer.start();
            LOGGER.info("sync producer start success... groupName={},namesrvAdrr={}",this.groupName,this.namesrvAddr);
        } catch (MQClientException e) {
            LOGGER.error("sync producer start failed... errorMsg={}",e.getErrorMessage());
            throw new RuntimeException(e);
        }

        //返回Bean
        return defaultMQProducer;
    }

}
