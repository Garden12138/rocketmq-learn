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
 * 批量生产者配置类 用于配置批量生产者Bean
 * Created by Garden on 2020-12-10 17:10
 */
@Configuration
public class BatchProducerConfig {

    public static final Logger LOGGER = LoggerFactory.getLogger(BatchProducerConfig.class);

    @Value("${rocketmq.producer.batch.groupName}")
    private String groupName;
    @Value("${rocketmq.producer.batch.namesrvAdrr}")
    private String namesrvAddr;

    @Bean(name = "batchProducer")
    @ConditionalOnMissingBean
    public DefaultMQProducer batchProducer() throws RuntimeException{

        //构建批量生产者对象，设置属性
        DefaultMQProducer defaultMQProducer = new DefaultMQProducer(this.groupName);
        //设置NameServer的地址，Producer启动后通过NameServer获取目标Topic的路由信息
        defaultMQProducer.setNamesrvAddr(this.namesrvAddr);

        //启动实例
        try {
            defaultMQProducer.start();
            LOGGER.info("batch producer start success... groupName={},namesrvAdrr={}",this.groupName,this.namesrvAddr);
        } catch (MQClientException e) {
            LOGGER.error("batch producer start failed... errorMsg={}",e.getErrorMessage());
            throw new RuntimeException(e);
        }

        //返回Bean
        return defaultMQProducer;
    }

}
