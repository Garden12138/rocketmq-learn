package com.garden.rocketmq.learn.samples.config.producer;

import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

/**
 * 异步生产者配置类 用于配置异步生产者Bean
 * Created by Garden on 2020-12-02 17:10
 */
@Configuration
public class AsyncProducerConfig {

    public static final Logger LOGGER = LoggerFactory.getLogger(AsyncProducerConfig.class);

    @Value("${rocketmq.producer.async.groupName}")
    private String groupName;
    @Value("${rocketmq.producer.async.namesrvAdrr}")
    private String namesrvAddr;
    @Value("${rocketmq.producer.async.retryTimesWhenSendFailed}")
    private Integer retryTimesWhenSendFailed;

    @Bean(name = "asyncProducer")
    @ConditionalOnMissingBean
    @Primary
    public DefaultMQProducer asyncProducer() throws RuntimeException{

        //构建异步生产者对象，设置属性
        DefaultMQProducer defaultMQProducer = new DefaultMQProducer(this.groupName);
        //设置NameServer的地址，Producer启动后通过NameServer获取目标Topic的路由信息
        defaultMQProducer.setNamesrvAddr(this.namesrvAddr);
        //设置消息发送失败重试次数，默认为2次
        defaultMQProducer.setRetryTimesWhenSendFailed(this.retryTimesWhenSendFailed);

        //启动实例
        try {
            defaultMQProducer.start();
            LOGGER.info("async producer start success... groupName={},namesrvAdrr={}",this.groupName,this.namesrvAddr);
        } catch (MQClientException e) {
            LOGGER.error("async producer start failed... errorMsg={}",e.getErrorMessage());
            throw new RuntimeException(e);
        }

        //返回Bean
        return defaultMQProducer;
    }

}
