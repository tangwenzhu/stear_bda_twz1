package com.sensitivewords;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.ververica.cdc.connectors.base.options.StartupOptions;
import com.ververica.cdc.connectors.sqlserver.SqlServerSource;
import com.ververica.cdc.debezium.DebeziumSourceFunction;
import com.ververica.cdc.debezium.JsonDebeziumDeserializationSchema;
import lombok.SneakyThrows;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.util.Bytes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

public class busSyncSqlServerOmsSysData2Kafka {

    private static final Logger logger = LoggerFactory.getLogger(busSyncSqlServerOmsSysData2Kafka.class);

    // HBase 配置
    private static final String HBASE_ZOOKEEPER_QUORUM = "127.0.0.1";
    private static final String HBASE_ZOOKEEPER_PROPERTY_CLIENTPORT = "2181";
    private static final String HBASE_ORDER_TABLE = "oms_order_data";
    private static final String HBASE_COMMENT_TABLE = "oms_order_comments";
    private static final String HBASE_CF_DATA = "data";

    @SneakyThrows
    public static void main(String[] args) {
        logger.info("=== 启动 SQL Server CDC 到 HBase 作业 ===");

        // 设置 IPv4 优先
        System.setProperty("java.net.preferIPv4Stack", "true");
        System.setProperty("java.net.preferIPv6Addresses", "false");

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

        // 数据处理流水线
        SingleOutputStreamOperator<JSONObject> processedStream = datasourceStream
                .map(jsonStr -> {
                    try {
                        JSONObject data = JSON.parseObject(jsonStr);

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

                        // 修复操作类型识别
                        String operation = getOperationType(op);
                        logger.info("收到 CDC 数据，表: {}, 操作: {}", sourceTable, operation);

                        // 添加操作类型信息
                        data.put("_operation", operation);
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

                        logger.debug("处理表: {}", sourceTable);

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
                        return data;
                    }
                })
                .uid("processByTable")
                .name("processByTable");

        // 使用改进的 HBase Sink（带降级）
        processedStream.addSink(new ImprovedHBaseSink())
                .uid("hbaseSink")
                .name("hbaseSink");

        // 同时输出到控制台用于监控
        processedStream.addSink(new ConsoleMonitorSink())
                .uid("consoleMonitor")
                .name("consoleMonitor");

        logger.info("=== 开始执行 CDC 到 HBase 作业 ===");
        env.execute("SqlServerCDC2HBase-Improved");
    }

    // 修复操作类型识别
    private static String getOperationType(String op) {
        if (op == null) return "未知";
        switch (op) {
            case "c": return "新增";
            case "r": return "读取";
            case "u": return "更新";
            case "d": return "删除";
            default: return "未知(" + op + ")";
        }
    }

    // 改进的 HBase Sink（带降级机制）
    private static class ImprovedHBaseSink extends RichSinkFunction<JSONObject> {
        private Connection connection;
        private Table orderTable;
        private Table commentTable;
        private boolean hbaseAvailable = false;
        private final AtomicInteger successCount = new AtomicInteger(0);
        private final AtomicInteger errorCount = new AtomicInteger(0);
        private final AtomicInteger consoleCount = new AtomicInteger(0);

        @Override
        public void open(Configuration parameters) throws Exception {
            super.open(parameters);
            initializeHBase();
        }

        private void initializeHBase() {
            try {
                org.apache.hadoop.conf.Configuration hbaseConfig = HBaseConfiguration.create();
                hbaseConfig.set("hbase.zookeeper.quorum", HBASE_ZOOKEEPER_QUORUM);
                hbaseConfig.set("hbase.zookeeper.property.clientPort", HBASE_ZOOKEEPER_PROPERTY_CLIENTPORT);
                hbaseConfig.set("hbase.client.retries.number", "3");
                hbaseConfig.set("hbase.rpc.timeout", "10000");
                hbaseConfig.set("hbase.client.operation.timeout", "30000");

                logger.info("尝试连接 HBase: {}:{}", HBASE_ZOOKEEPER_QUORUM, HBASE_ZOOKEEPER_PROPERTY_CLIENTPORT);

                this.connection = ConnectionFactory.createConnection(hbaseConfig);

                // 测试连接
                try (Admin admin = connection.getAdmin()) {
                    boolean orderTableExists = admin.tableExists(TableName.valueOf(HBASE_ORDER_TABLE));
                    boolean commentTableExists = admin.tableExists(TableName.valueOf(HBASE_COMMENT_TABLE));
                    logger.info("HBase 表状态 - 订单表: {}, 评论表: {}", orderTableExists, commentTableExists);
                }

                this.orderTable = connection.getTable(TableName.valueOf(HBASE_ORDER_TABLE));
                this.commentTable = connection.getTable(TableName.valueOf(HBASE_COMMENT_TABLE));

                hbaseAvailable = true;
                logger.info("✓ HBase Sink 初始化成功");

            } catch (Exception e) {
                logger.error("✗ HBase 初始化失败，将使用控制台输出: {}", e.getMessage());
                hbaseAvailable = false;
            }
        }

        @Override
        public void invoke(JSONObject data, Context context) throws Exception {
            if (hbaseAvailable) {
                // 尝试写入 HBase
                try {
                    writeToHBase(data);
                    successCount.incrementAndGet();

                    if (successCount.get() % 10 == 0) {
                        logger.info("成功写入 HBase {} 条记录", successCount.get());
                    }

                } catch (Exception e) {
                    errorCount.incrementAndGet();
                    logger.error("HBase 写入失败 (第{}次)，降级到控制台: {}", errorCount.get(), e.getMessage());
                    writeToConsole(data);
                }
            } else {
                // 直接输出到控制台
                writeToConsole(data);
            }
        }

        private void writeToHBase(JSONObject data) throws Exception {
            JSONObject source = data.getJSONObject("source");
            String tableName = source.getString("table");
            String op = data.getString("op");

            if ("oms_order_dtl".equals(tableName)) {
                processOrderDataForHBase(data, op);
            } else if ("oms_order_user_comment".equals(tableName)) {
                processCommentDataForHBase(data, op);
            }
        }

        private void writeToConsole(JSONObject data) {
            int count = consoleCount.incrementAndGet();
            JSONObject source = data.getJSONObject("source");
            String tableName = source != null ? source.getString("table") : "unknown";
            String op = data.getString("op");
            String operation = getOperationType(op);

            JSONObject after = data.getJSONObject("after");
            if (after != null) {
                logger.info("控制台输出 [{}] - 表: {}, 操作: {}, 数据: {}",
                        count, tableName, operation, after.toJSONString());
            }

            if (count % 20 == 0) {
                logger.info("=== 控制台输出统计: {} 条 ===", count);
            }
        }

        private void processOrderDataForHBase(JSONObject data, String op) throws Exception {
            JSONObject after = data.getJSONObject("after");
            JSONObject before = data.getJSONObject("before");

            if ("d".equals(op) && before != null) {
                String orderId = before.getString("order_id");
                if (orderId != null) {
                    Delete delete = new Delete(Bytes.toBytes(orderId));
                    orderTable.delete(delete);
                    logger.debug("HBase 删除订单: {}", orderId);
                }
            } else if (after != null) {
                String orderId = after.getString("order_id");
                if (orderId != null) {
                    Put put = createOrderPut(after, orderId);
                    orderTable.put(put);
                    logger.debug("HBase 写入订单: {}, 操作: {}", orderId, op);
                }
            }
        }

        private void processCommentDataForHBase(JSONObject data, String op) throws Exception {
            JSONObject after = data.getJSONObject("after");
            JSONObject before = data.getJSONObject("before");

            if ("d".equals(op) && before != null) {
                String commentId = before.getString("comment_id");
                if (commentId != null) {
                    Delete delete = new Delete(Bytes.toBytes(commentId));
                    commentTable.delete(delete);
                    logger.debug("HBase 删除评论: {}", commentId);
                }
            } else if (after != null) {
                String commentId = after.getString("comment_id");
                if (commentId == null) {
                    String orderId = after.getString("order_id");
                    String userId = after.getString("user_id");
                    commentId = orderId + "_" + userId + "_" + System.currentTimeMillis();
                }

                Put put = createCommentPut(after, commentId);
                commentTable.put(put);
                logger.debug("HBase 写入评论: {}, 操作: {}", commentId, op);
            }
        }

        private Put createOrderPut(JSONObject data, String rowKey) {
            Put put = new Put(Bytes.toBytes(rowKey));

            for (String key : data.keySet()) {
                Object value = data.get(key);
                if (value != null) {
                    put.addColumn(
                            Bytes.toBytes(HBASE_CF_DATA),
                            Bytes.toBytes(key),
                            Bytes.toBytes(value.toString())
                    );
                }
            }

            put.addColumn(
                    Bytes.toBytes(HBASE_CF_DATA),
                    Bytes.toBytes("hbase_update_time"),
                    Bytes.toBytes(String.valueOf(System.currentTimeMillis()))
            );

            return put;
        }

        private Put createCommentPut(JSONObject data, String rowKey) {
            Put put = new Put(Bytes.toBytes(rowKey));

            for (String key : data.keySet()) {
                Object value = data.get(key);
                if (value != null) {
                    put.addColumn(
                            Bytes.toBytes(HBASE_CF_DATA),
                            Bytes.toBytes(key),
                            Bytes.toBytes(value.toString())
                    );
                }
            }

            put.addColumn(
                    Bytes.toBytes(HBASE_CF_DATA),
                    Bytes.toBytes("hbase_update_time"),
                    Bytes.toBytes(String.valueOf(System.currentTimeMillis()))
            );

            return put;
        }

        @Override
        public void close() throws Exception {
            if (orderTable != null) orderTable.close();
            if (commentTable != null) commentTable.close();
            if (connection != null) connection.close();

            logger.info("HBase Sink 关闭 - 成功: {}, 失败: {}, 控制台: {}",
                    successCount.get(), errorCount.get(), consoleCount.get());
            super.close();
        }
    }

    // 控制台监控 Sink
    private static class ConsoleMonitorSink extends RichSinkFunction<JSONObject> {
        private final AtomicInteger totalCount = new AtomicInteger(0);

        @Override
        public void invoke(JSONObject data, Context context) throws Exception {
            int count = totalCount.incrementAndGet();
            if (count % 50 == 0) {
                JSONObject source = data.getJSONObject("source");
                String tableName = source != null ? source.getString("table") : "unknown";
                logger.info("监控统计 - 总处理: {} 条, 当前表: {}", count, tableName);
            }
        }
    }

    // 原有的数据处理方法
    private static JSONObject processOrderData(JSONObject data) {
        try {
            if (data == null) return new JSONObject();

            String op = data.getString("op");
            logger.debug("处理订单数据，操作类型: {}", getOperationType(op));

            if (data.containsKey("after")) {
                JSONObject after = data.getJSONObject("after");
                if (after != null) {
                    fixOrderDataFields(after);
                    after.put("_source_table", "oms_order_dtl");
                }
            }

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
            return data;
        }
    }

    private static JSONObject processCommentData(JSONObject data) {
        try {
            if (data == null) return new JSONObject();

            String op = data.getString("op");
            logger.debug("处理评论数据，操作类型: {}", getOperationType(op));

            if (data.containsKey("after")) {
                JSONObject after = data.getJSONObject("after");
                if (after != null) {
                    fixCommentDataFields(after);
                    after.put("_source_table", "oms_order_user_comment");
                }
            }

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
        if (data == null || data.isEmpty()) return;
        ensureFieldExists(data, "user_comment", "");
        ensureFieldExists(data, "order_id", "");
        fixNumericField(data, "sale_amount");
        fixNumericField(data, "total_amount");
        fixNumericField(data, "sale_num", "int");
    }

    private static void fixCommentDataFields(JSONObject data) {
        if (data == null || data.isEmpty()) return;
        ensureFieldExists(data, "user_comment", "");
        ensureFieldExists(data, "order_id", "");
        ensureFieldExists(data, "user_id", "");
        fixTimestampField(data, "ts");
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
                data.put(fieldName, Long.parseLong(strValue));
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
        }
    }

    private static Properties getDebeziumProperties() {
        Properties props = new Properties();
        props.put("snapshot.mode", "initial");
        props.put("snapshot.locking.mode", "none");
        props.put("snapshot.fetch.size", "100");
        props.put("database.hostname", "localhost");
        props.put("database.port", "1433");
        props.put("database.user", "sa");
        props.put("database.password", "Twz123../");
        props.put("database.dbname", "realtime_v3");
        props.put("database.server.name", "sqlserver-cdc-pipeline");
        props.put("table.include.list", "dbo.oms_order_dtl,dbo.oms_order_user_comment");
        props.put("database.history.skip.unparseable.ddl", "true");
        props.put("provide.transaction.metadata", "false");
        props.put("include.schema.changes", "false");
        props.put("decimal.handling.mode", "double");
        props.put("bigint.unsigned.handling.mode", "long");
        props.put("binary.handling.mode", "base64");
        props.put("max.batch.size", "500");
        props.put("max.queue.size", "2000");
        props.put("poll.interval.ms", "1000");
        props.put("connect.timeout.ms", "10000");
        props.put("request.timeout.ms", "10000");
        props.put("heartbeat.interval.ms", "10000");
        return props;
    }
}