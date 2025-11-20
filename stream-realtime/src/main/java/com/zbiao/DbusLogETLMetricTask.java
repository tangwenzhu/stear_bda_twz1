package com.zbiao;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import utils.KafkaUtils;
import utils.WaterMarkUtils;

import java.sql.Connection;
import java.sql.DriverManager;
import java.text.SimpleDateFormat;
import java.util.Date;


//历史天 + 当天 每个页面的总体访问量

public class DbusLogETLMetricTask {

    private static final String KAFKA_BOTSTRAP_SERVERS = "172.23.14.62:9092";
    private static final String KAFKA_LOG_TOPIC = "realtime_v3_logs";

    // Doris 配置
    private static final String DORIS_FE_NODES = "172.23.14.62:9030";
    private static final String DORIS_DATABASE = "log_analysis";
    private static final String DORIS_USERNAME = "root";
    private static final String DORIS_PASSWORD = "";
    private static final String DORIS_TABLE = "page_pv_daily";

    public static void main(String[] args) throws Exception {
        System.setProperty("HADOOP_USER_NAME", "root");

        // 🔥 老版本兼容配置
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        // 老版本禁用检查点的方式：设置很长的间隔
        env.enableCheckpointing(Long.MAX_VALUE); // 相当于禁用检查点
        env.setRestartStrategy(RestartStrategies.noRestart()); // 不重启

        // 1. 测试 Doris 连接
        if (!testDorisConnection()) {
            System.err.println("❌ Doris 连接测试失败");
            return;
        }

        // 创建 Doris 表（如果不存在）
        createDorisTableIfNotExists();

        DataStreamSource<String> originKafkaLogDs = env.fromSource(
                KafkaUtils.buildKafkaSecureSource(KAFKA_BOTSTRAP_SERVERS, KAFKA_LOG_TOPIC, new Date().toString(), OffsetsInitializer.earliest()),
                WaterMarkUtils.publicAssignWatermarkStrategy("ts", 5L),
                "_log_kafka_source_realtime_v3_logs"
        );

        // 1️⃣ 解析日志
        SingleOutputStreamOperator<Tuple2<String, String>> pageAndDateDs = originKafkaLogDs
                .map(new MapFunction<String, Tuple2<String, String>>() {
                    @Override
                    public Tuple2<String, String> map(String json) throws Exception {
                        try {
                            JSONObject obj = JSON.parseObject(json);

                            // 处理page_id为null的情况
                            String pageId = obj.getString("page_id");
                            if (pageId == null || pageId.trim().isEmpty()) {
                                String path = obj.getString("path");
                                String logType = obj.getString("log_type");

                                if (path != null && !path.trim().isEmpty()) {
                                    pageId = "path_" + path;
                                } else if (logType != null && !logType.trim().isEmpty()) {
                                    pageId = "type_" + logType;
                                } else {
                                    pageId = "unknown_page";
                                }
                                System.out.println("⚠️ page_id is null, using: " + pageId);
                            }

                            long ts = obj.getLongValue("ts");
                            int len = String.valueOf(ts).length();

                            if (len == 10) {
                                ts = ts * 1000L;
                            } else if (len == 16) {
                                ts = ts / 1000L;
                            }

                            String date = new SimpleDateFormat("yyyy-MM-dd").format(new Date(ts));
                            return Tuple2.of(pageId.trim(), date);

                        } catch (Exception e) {
                            System.err.println("❌ Parse error: " + e.getMessage());
                            return Tuple2.of("error_page", new SimpleDateFormat("yyyy-MM-dd").format(new Date()));
                        }
                    }
                })
                .returns(Types.TUPLE(Types.STRING, Types.STRING))
                .filter(t -> !t.f0.isEmpty() && !t.f1.isEmpty());

        // 2️⃣ 按 page_id + 日期 分组
        KeyedStream<Tuple2<String, String>, String> keyed = pageAndDateDs
                .keyBy(t -> t.f0 + "_" + t.f1);

        // 3️⃣ 使用状态计算累积访问量
        SingleOutputStreamOperator<String> pvCountStream = keyed.process(new KeyedProcessFunction<String, Tuple2<String, String>, String>() {
            private transient ValueState<Long> countState;

            @Override
            public void open(Configuration parameters) {
                ValueStateDescriptor<Long> desc = new ValueStateDescriptor<>("pv_count", Long.class);
                countState = getRuntimeContext().getState(desc);
            }

            @Override
            public void processElement(Tuple2<String, String> value, Context ctx, Collector<String> out) throws Exception {
                Long currentCount = countState.value();
                if (currentCount == null) currentCount = 0L;
                currentCount++;
                countState.update(currentCount);

                JSONObject result = new JSONObject();
                result.put("page_id", value.f0);
                result.put("log_date", value.f1);
                result.put("total_pv", currentCount);
                result.put("update_time", new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date()));

                out.collect(result.toJSONString());
                System.out.println("📊 PV Updated - Page: " + value.f0 + ", Date: " + value.f1 + ", PV: " + currentCount);
            }
        });

        // 4️⃣ 输出到控制台
        pvCountStream.print().name("PV Count Output");

        // 5️⃣ 写入Doris
        pvCountStream.addSink(
                JdbcSink.sink(
                        "INSERT INTO " + DORIS_TABLE + " (page_id, log_date, total_pv, update_time) " +
                                "VALUES (?, ?, ?, ?)",
                        (statement, jsonStr) -> {
                            try {
                                JSONObject obj = JSON.parseObject(jsonStr);

                                String pageId = obj.getString("page_id");
                                String logDate = obj.getString("log_date");
                                long totalPv = obj.getLongValue("total_pv");
                                String updateTime = obj.getString("update_time");

                                statement.setString(1, pageId);
                                statement.setDate(2, java.sql.Date.valueOf(logDate));
                                statement.setLong(3, totalPv);
                                statement.setString(4, updateTime);

                                System.out.println("💾 Saving to Doris: " + pageId + " | " + logDate + " | PV: " + totalPv);

                            } catch (Exception e) {
                                System.err.println("❌ Sink Error: " + e.getMessage());
                                System.err.println("Problematic JSON: " + jsonStr);
                            }
                        },
                        JdbcExecutionOptions.builder()
                                .withBatchSize(10)
                                .withBatchIntervalMs(2000)
                                .withMaxRetries(3)
                                .build(),
                        new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                                .withUrl("jdbc:mysql://" + DORIS_FE_NODES + "/" + DORIS_DATABASE +
                                        "?useUnicode=true&characterEncoding=utf-8&useSSL=false&serverTimezone=Asia/Shanghai")
                                .withDriverName("com.mysql.cj.jdbc.Driver")
                                .withUsername(DORIS_USERNAME)
                                .withPassword(DORIS_PASSWORD)
                                .build()
                )
        ).name("Doris PV Sink").setParallelism(1);

        System.out.println("🚀 Starting Flink PV Metric job with Doris output...");
        env.execute("Page PV Metric with Doris Sink");
    }

    /**
     * 测试 Doris 数据库连接
     */
    private static boolean testDorisConnection() {
        String url = "jdbc:mysql://" + DORIS_FE_NODES + "/" + DORIS_DATABASE +
                "?useUnicode=true&characterEncoding=utf-8&useSSL=false&serverTimezone=Asia/Shanghai";

        System.out.println("🔗 Testing Doris connection...");
        System.out.println("📝 URL: " + url);

        try (Connection connection = DriverManager.getConnection(url, DORIS_USERNAME, DORIS_PASSWORD)) {
            System.out.println("✅ Doris connection test successful!");
            return true;
        } catch (Exception e) {
            System.err.println("❌ Doris connection test failed: " + e.getMessage());
            return false;
        }
    }

    /**
     * 创建 Doris PV统计表
     */
    private static void createDorisTableIfNotExists() {
        String url = "jdbc:mysql://" + DORIS_FE_NODES + "/" + DORIS_DATABASE +
                "?useUnicode=true&characterEncoding=utf-8&useSSL=false&serverTimezone=Asia/Shanghai";

        String createTableSQL = "CREATE TABLE IF NOT EXISTS " + DORIS_TABLE + " (\n" +
                "    page_id VARCHAR(100),\n" +
                "    log_date DATE,\n" +
                "    total_pv BIGINT,\n" +
                "    update_time DATETIME\n" +
                ") ENGINE=OLAP\n" +
                "UNIQUE KEY(page_id, log_date)\n" +
                "DISTRIBUTED BY HASH(page_id, log_date) BUCKETS 8\n" +
                "PROPERTIES (\n" +
                "    \"replication_num\" = \"1\",\n" +
                "    \"enable_unique_key_merge_on_write\" = \"true\"\n" +
                ")";

        System.out.println("🔨 Creating Doris PV table if not exists...");

        try (Connection connection = DriverManager.getConnection(url, DORIS_USERNAME, DORIS_PASSWORD);
             java.sql.Statement statement = connection.createStatement()) {

            boolean result = statement.execute(createTableSQL);
            System.out.println("✅ Doris PV table creation executed successfully!");

        } catch (Exception e) {
            System.err.println("❌ Doris table creation failed: " + e.getMessage());
        }
    }
}