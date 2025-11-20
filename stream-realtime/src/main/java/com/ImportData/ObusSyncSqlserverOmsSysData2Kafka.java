package com.ImportData;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.func.MapMergeJsonData;
import com.ververica.cdc.connectors.base.options.StartupOptions;
import com.ververica.cdc.connectors.sqlserver.SqlServerSource;
import com.ververica.cdc.debezium.DebeziumSourceFunction;
import com.ververica.cdc.debezium.JsonDebeziumDeserializationSchema;
import lombok.SneakyThrows;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import utils.ConfigUtils;
import utils.KafkaUtils;

import java.util.Properties;

public class ObusSyncSqlserverOmsSysData2Kafka {


//    private static final String KAFKA_BOTSTRAP_SERVERS = ConfigUtils.getString("kafka.bootstrap.servers");
//
//    private static final String OMS_ORDER_INFO_REALTIME_ORIGIN_TOPIC = "realtime_v3_order_info";
//    private static final String FLINK_UID_VERSION = "_v1";


    @SneakyThrows
    public static void main(String[] args) {

//        boolean kafkaTopicDeFlag = KafkaUtils.kafkaTopicExists(KAFKA_BOTSTRAP_SERVERS, OMS_ORDER_INFO_REALTIME_ORIGIN_TOPIC);
//        KafkaUtils.createKafkaTopic(KAFKA_BOTSTRAP_SERVERS,OMS_ORDER_INFO_REALTIME_ORIGIN_TOPIC,3,(short)1,kafkaTopicDeFlag);


        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 基本配置
        env.enableCheckpointing(60000);
        env.getCheckpointConfig().setCheckpointStorage("file:///F://Fink_cdc");
        env.setParallelism(1);

        Properties debeziumProperties = new Properties();
        debeziumProperties.put("snapshot.mode", "initial");
        debeziumProperties.put("database.history.store.only.monitored.tables.ddl", "true");
        debeziumProperties.put("snapshot.locking.mode", "none");
        debeziumProperties.put("snapshot.fetch.size", 200);

        // 添加 CDC 相关配置
        debeziumProperties.put("capture.instance.default.retention", 1440);
        debeziumProperties.put("capture.instance.default.cleanup", "true");
        debeziumProperties.put("max.batch.size", 2000);
        debeziumProperties.put("max.queue.size", 8000);
        debeziumProperties.put("poll.interval.ms", 1000);

        DebeziumSourceFunction<String> sqlServerSource = SqlServerSource.<String>builder()
                .hostname("localhost")
                .port(1433)
                .username("sa")
                .password("Twz123../")
                .database("realtime_v3")
                .tableList("dbo.oms_order_dtl")
                .startupOptions(StartupOptions.initial())
                .debeziumProperties(debeziumProperties)
                .deserializer(new JsonDebeziumDeserializationSchema())
                .build();

        DataStreamSource<String> datasourceStream = env.addSource(sqlServerSource);

        SingleOutputStreamOperator<JSONObject> converStr2JsonDs = datasourceStream.map(JSON::parseObject)
                .uid("converStr2JsonDs")
                .name("converStr2JsonDs");

        converStr2JsonDs.print("=======>");


//        SingleOutputStreamOperator<JSONObject> resultJsonDs = converStr2JsonDs.map(new MapMergeJsonData())
//                .uid("_MapMergeJsonData" + FLINK_UID_VERSION)
//                .name("MapMergeJsonData");
//
//
////
//        SingleOutputStreamOperator<String> jsonobj2str = resultJsonDs.map(JSONObject::toString)
//                .uid("resultJsonDs" + FLINK_UID_VERSION)
//                .name("resultJsonDs");
//
//        jsonobj2str.print("Sink To Kafka Data: ->");
//        jsonobj2str.sinkTo(
//                KafkaUtils.buildKafkaSinkOrigin(KAFKA_BOTSTRAP_SERVERS,OMS_ORDER_INFO_REALTIME_ORIGIN_TOPIC)
//        );


        env.execute("ObusSyncSqlserverOmsSysData2Kafka");
    }
}