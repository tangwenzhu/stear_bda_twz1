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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import utils.ConfigUtils;
import utils.KafkaUtils;

import java.util.Properties;

public class busSyncSqlServerOmsSysData2Kafka {

    private static final String KAFKA_BOTSTRAP_SERVERS = ConfigUtils.getString("kafka.bootstrap.servers");
    private static final String OMS_ORDER_INFO_REALTIME_ORIGIN_TOPIC = "realtime_v3_order_info";
    private static final String FLINK_UID_VERSION = "_v1";

    private static final Logger logger = LoggerFactory.getLogger(busSyncSqlServerOmsSysData2Kafka.class);

    @SneakyThrows
    public static void main(String[] args) {
        logger.info("=== 启动 SQL Server CDC 到 Kafka 作业（修复空指针问题）===");

        // 检查并创建 Kafka Topic
        boolean kafkaTopicDeFlag = KafkaUtils.kafkaTopicExists(KAFKA_BOTSTRAP_SERVERS, OMS_ORDER_INFO_REALTIME_ORIGIN_TOPIC);
        KafkaUtils.createKafkaTopic(KAFKA_BOTSTRAP_SERVERS, OMS_ORDER_INFO_REALTIME_ORIGIN_TOPIC, 3, (short) 1, kafkaTopicDeFlag);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(30000);
        env.getCheckpointConfig().setCheckpointStorage("file:///F://Flink_cdc");
        env.setParallelism(1);

        Properties debeziumProperties = getDebeziumProperties();

        DebeziumSourceFunction<String> sqlServerSource = SqlServerSource.<String>builder()
                .hostname("localhost")
                .port(1433)
                .username("sa")
                .password("Twz123../")
                .database("realtime_v3")
                .tableList("dbo.oms_order_dtl", "dbo.oms_order_user_comment")
                .startupOptions(StartupOptions.initial())
                .debeziumProperties(debeziumProperties)
                .deserializer(new JsonDebeziumDeserializationSchema())
                .build();

        DataStreamSource<String> datasourceStream = env.addSource(sqlServerSource);

        // 数据处理流水线 - 添加空值检查
        SingleOutputStreamOperator<JSONObject> processedStream = datasourceStream
                .map(jsonStr -> {
                    try {
                        logger.info("原始CDC数据: {}", jsonStr); // 添加原始数据日志
                        JSONObject data = JSON.parseObject(jsonStr);

                        // 检查必要字段是否存在
                        if (!data.containsKey("source")) {
                            logger.warn("CDC数据缺少source字段: {}", jsonStr);
                            return new JSONObject();
                        }

                        JSONObject source = data.getJSONObject("source");
                        if (source == null || !source.containsKey("table")) {
                            logger.warn("CDC数据source字段不完整: {}", jsonStr);
                            return new JSONObject();
                        }

                        String sourceTable = source.getString("table");
                        String op = data.getString("op");
                        logger.info("收到 CDC 数据，表: {}, 操作: {}", sourceTable, op);
                        return data;
                    } catch (Exception e) {
                        logger.error("解析 JSON 失败: {}, 错误: {}", jsonStr, e.getMessage());
                        return new JSONObject();
                    }
                })
                .uid("parseJsonDs")
                .name("parseJsonDs")
                .filter(data -> !data.isEmpty())
                .map(data -> {
                    try {
                        // 安全地获取表名
                        JSONObject source = data.getJSONObject("source");
                        if (source == null) {
                            logger.warn("数据缺少source字段: {}", data);
                            return data;
                        }

                        String sourceTable = source.getString("table");
                        if (sourceTable == null) {
                            logger.warn("source字段缺少table: {}", data);
                            return data;
                        }

                        logger.info("处理表: {}", sourceTable);

                        if ("oms_order_dtl".equals(sourceTable)) {
                            return processOrderData(data);
                        } else if ("oms_order_user_comment".equals(sourceTable)) {
                            return processCommentData(data);
                        } else {
                            logger.warn("未知表: {}", sourceTable);
                            return data;
                        }
                    } catch (Exception e) {
                        logger.error("处理数据失败: {}, 错误: {}", data, e.getMessage(), e);
                        // 返回原始数据，避免整个作业失败
                        return data;
                    }
                })
                .uid("processByTable")
                .name("processByTable");

        // 输出到 Kafka
        SingleOutputStreamOperator<String> kafkaOutput = processedStream
                .map(data -> {
                    try {
                        String result = data.toString();
                        logger.info("发送到 Kafka: {}", result.length() > 200 ? result.substring(0, 200) + "..." : result);
                        return result;
                    } catch (Exception e) {
                        logger.error("序列化数据失败: {}", e.getMessage());
                        return "{}";
                    }
                })
                .uid("kafkaOutput")
                .name("kafkaOutput")
                .filter(str -> !str.equals("{}")); // 过滤空数据

        kafkaOutput.print("Kafka 输出");
        kafkaOutput.sinkTo(KafkaUtils.buildKafkaSinkOrigin(KAFKA_BOTSTRAP_SERVERS, OMS_ORDER_INFO_REALTIME_ORIGIN_TOPIC));

        logger.info("=== 开始执行 CDC 作业 ===");
        env.execute("SqlServerCDC2Kafka-WithComments");
    }

    private static JSONObject processOrderData(JSONObject data) {
        try {
            if (data == null) {
                logger.warn("processOrderData: 输入数据为null");
                return new JSONObject();
            }

            String op = data.getString("op");
            logger.info("处理订单数据，操作类型: {}", op);

            // 处理 after 数据
            if (data.containsKey("after")) {
                JSONObject after = data.getJSONObject("after");
                if (after != null) {
                    fixOrderDataFields(after);
                    // 添加表标识
                    after.put("_source_table", "oms_order_dtl");
                }
            }

            // 处理 before 数据
            if (data.containsKey("before")) {
                JSONObject before = data.getJSONObject("before");
                if (before != null) {
                    fixOrderDataFields(before);
                    before.put("_source_table", "oms_order_dtl");
                }
            }

            return data;
        } catch (Exception e) {
            logger.error("处理订单数据失败: {}", e.getMessage(), e);
            return data; // 返回原始数据
        }
    }

    private static JSONObject processCommentData(JSONObject data) {
        try {
            if (data == null) {
                logger.warn("processCommentData: 输入数据为null");
                return new JSONObject();
            }

            String op = data.getString("op");
            logger.info("处理评论数据，操作类型: {}", op);

            // 处理 after 数据
            if (data.containsKey("after")) {
                JSONObject after = data.getJSONObject("after");
                if (after != null) {
                    fixCommentDataFields(after);
                    // 添加表标识
                    after.put("_source_table", "oms_order_user_comment");
                }
            }

            // 处理 before 数据
            if (data.containsKey("before")) {
                JSONObject before = data.getJSONObject("before");
                if (before != null) {
                    fixCommentDataFields(before);
                    before.put("_source_table", "oms_order_user_comment");
                }
            }

            return data;
        } catch (Exception e) {
            logger.error("处理评论数据失败: {}", e.getMessage(), e);
            return data;
        }
    }

    private static void fixOrderDataFields(JSONObject data) {
        if (data == null || data.isEmpty()) {
            logger.warn("fixOrderDataFields: 数据为空");
            return;
        }

        logger.info("修复订单数据字段，原始字段: {}", data.keySet());

        // 确保 user_comment 字段存在且正确
        if (!data.containsKey("user_comment")) {
            data.put("user_comment", "");
            logger.info("订单数据添加缺失的 user_comment 字段");
        }

        // 修复数值字段
        fixNumericField(data, "sale_amount");
        fixNumericField(data, "total_amount");
        fixNumericField(data, "sale_num", "int");

        // 修复布尔字段
        if (data.containsKey("is_online_sales")) {
            Object onlineSales = data.get("is_online_sales");
            if (onlineSales instanceof String) {
                String strValue = (String) onlineSales;
                data.put("is_online_sales", "1".equals(strValue) || "true".equalsIgnoreCase(strValue));
            }
        }

        logger.info("修复后订单字段: {}", data.keySet());
    }

    private static void fixCommentDataFields(JSONObject data) {
        if (data == null || data.isEmpty()) {
            logger.warn("fixCommentDataFields: 数据为空");
            return;
        }

        logger.info("修复评论数据字段，原始字段: {}", data.keySet());

        // 确保评论表必要字段存在
        ensureFieldExists(data, "user_comment", "");
        ensureFieldExists(data, "order_id", "");
        ensureFieldExists(data, "user_id", "");

        // 修复时间字段
        fixTimestampField(data, "ts");

        logger.info("修复后评论字段: {}", data.keySet());
    }

    private static void fixNumericField(JSONObject data, String fieldName) {
        fixNumericField(data, fieldName, "double");
    }

    private static void fixNumericField(JSONObject data, String fieldName, String type) {
        if (data == null || !data.containsKey(fieldName)) return;

        Object value = data.get(fieldName);
        try {
            if (value instanceof String) {
                String strValue = (String) value;
                if ("int".equals(type)) {
                    data.put(fieldName, Integer.parseInt(strValue));
                } else {
                    data.put(fieldName, Double.parseDouble(strValue));
                }
                logger.info("转换 {}: {} -> {}", fieldName, strValue, data.get(fieldName));
            }
        } catch (Exception e) {
            logger.warn("字段 {} 转换失败: {}", fieldName, value);
            if ("int".equals(type)) {
                data.put(fieldName, 0);
            } else {
                data.put(fieldName, 0.0);
            }
        }
    }

    private static void fixTimestampField(JSONObject data, String fieldName) {
        if (data == null || !data.containsKey(fieldName)) return;

        Object value = data.get(fieldName);
        try {
            if (value instanceof String) {
                String strValue = (String) value;
                // 尝试解析时间戳
                long timestamp = Long.parseLong(strValue);
                data.put(fieldName, timestamp);
            }
        } catch (Exception e) {
            logger.warn("时间戳字段 {} 转换失败: {}", fieldName, value);
            data.put(fieldName, System.currentTimeMillis());
        }
    }

    private static void ensureFieldExists(JSONObject data, String field, Object defaultValue) {
        if (data == null) return;

        if (!data.containsKey(field)) {
            data.put(field, defaultValue);
            logger.info("添加缺失字段: {}", field);
        }
    }

    private static Properties getDebeziumProperties() {
        Properties props = new Properties();

        // 基本配置
        props.put("snapshot.mode", "initial");
        props.put("snapshot.locking.mode", "none");
        props.put("snapshot.fetch.size", "100");

        // 连接配置
        props.put("database.hostname", "localhost");
        props.put("database.port", "1433");
        props.put("database.user", "sa");
        props.put("database.password", "Twz123../");
        props.put("database.dbname", "realtime_v3");
        props.put("database.server.name", "sqlserver-cdc-pipeline");

        // 表包含配置
        props.put("table.include.list", "dbo.oms_order_dtl,dbo.oms_order_user_comment");

        // 绕过 Agent 依赖的配置
        props.put("database.history.skip.unparseable.ddl", "true");
        props.put("provide.transaction.metadata", "false");
        props.put("include.schema.changes", "false");

        // 数据类型处理
        props.put("decimal.handling.mode", "double");
        props.put("bigint.unsigned.handling.mode", "long");
        props.put("binary.handling.mode", "base64");

        // 性能配置
        props.put("max.batch.size", "500");
        props.put("max.queue.size", "2000");
        props.put("poll.interval.ms", "1000");
        props.put("connect.timeout.ms", "10000");
        props.put("request.timeout.ms", "10000");

        // 心跳配置
        props.put("heartbeat.interval.ms", "10000");

        return props;
    }
}