package com.garden.rocketmq.learn.samples;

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
    @Value("${rocketmq.producer.sync.namesrvAddr}")
    private String namesrvAddr;

    @Bean
    @ConditionalOnMissingBean
    public DefaultMQProducer defaultMQProducer() throws RuntimeException{
        //配置属性
        DefaultMQProducer defaultMQProducer = new DefaultMQProducer(this.groupName);
        defaultMQProducer.setNamesrvAddr(this.namesrvAddr);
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
