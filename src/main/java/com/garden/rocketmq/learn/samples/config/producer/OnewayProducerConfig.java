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
 * 单向生产者配置类 用于配置单向生产者Bean
 * Created by Garden on 2020-12-10 17:10
 */
@Configuration
public class OnewayProducerConfig {

    public static final Logger LOGGER = LoggerFactory.getLogger(OnewayProducerConfig.class);

    @Value("${rocketmq.producer.oneway.groupName}")
    private String groupName;
    @Value("${rocketmq.producer.oneway.namesrvAdrr}")
    private String namesrvAddr;

    @Bean(name = "onewayProducer")
    @ConditionalOnMissingBean
    public DefaultMQProducer onewayProducer() throws RuntimeException{

        //构建异步生产者对象，设置属性
        DefaultMQProducer defaultMQProducer = new DefaultMQProducer(this.groupName);
        //设置NameServer的地址，Producer启动后通过NameServer获取目标Topic的路由信息
        defaultMQProducer.setNamesrvAddr(this.namesrvAddr);

        //启动实例
        try {
            defaultMQProducer.start();
            LOGGER.info("oneway producer start success... groupName={},namesrvAdrr={}",this.groupName,this.namesrvAddr);
        } catch (MQClientException e) {
            LOGGER.error("oneway producer start failed... errorMsg={}",e.getErrorMessage());
            throw new RuntimeException(e);
        }

        //返回Bean
        return defaultMQProducer;
    }

}
