package com.zbiao;


import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple3;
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
import utils.IpUtils;
import utils.KafkaUtils;
import utils.WaterMarkUtils;

import java.sql.Connection;
import java.sql.DriverManager;
import java.text.SimpleDateFormat;
import java.util.*;


//3. 历史天 + 当天 登陆区域的全国热力情况(每个地区的访问值)


public class DbusLogETLMetricChinaMap {

    private static final String KAFKA_BOTSTRAP_SERVERS = "172.23.14.62:9092";
    private static final String KAFKA_LOG_TOPIC = "realtime_v3_logs";

    // Doris 配置
    private static final String DORIS_FE_NODES = "172.23.14.62:9030";
    private static final String DORIS_DATABASE = "log_analysis";
    private static final String DORIS_USERNAME = "root";
    private static final String DORIS_PASSWORD = "";
    private static final String DORIS_TABLE = "province_daily_visits";

    public static void main(String[] args) throws Exception {
        System.setProperty("HADOOP_USER_NAME","root");

        // 🔥 简化配置 - 禁用检查点
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.setRestartStrategy(RestartStrategies.noRestart()); // 不重启

        // 1. 测试 Doris 连接
        if (!testDorisConnection()) {
            System.err.println("❌ Doris 连接测试失败");
            return;
        }

        // 创建 Doris 表（如果不存在）
        createDorisTableIfNotExists();

        // 1️⃣ 读取 Kafka 数据
        DataStreamSource<String> originKafkaLogDs = env.fromSource(
                KafkaUtils.buildKafkaSecureSource(KAFKA_BOTSTRAP_SERVERS, KAFKA_LOG_TOPIC, new Date().toString(), OffsetsInitializer.earliest()),
                WaterMarkUtils.publicAssignWatermarkStrategy("ts", 5L),
                "_log_kafka_source_realtime_v3_logs"
        );

        // 2️⃣ 解析日志：提取省份、日期和计数
        SingleOutputStreamOperator<Tuple3<String, String, Long>> provinceDateCountDs = originKafkaLogDs
                .flatMap(new RichFlatMapFunction<String, Tuple3<String, String, Long>>() {
                    private transient SimpleDateFormat dateFormat;

                    @Override
                    public void open(Configuration parameters) {
                        dateFormat = new SimpleDateFormat("yyyy-MM-dd");
                    }

                    @Override
                    public void flatMap(String json, Collector<Tuple3<String, String, Long>> out) throws Exception {
                        try {
                            JSONObject obj = JSON.parseObject(json);

                            // 获取IP信息
                            JSONObject gis = obj.getJSONObject("gis");
                            if (gis == null) {
                                return;
                            }

                            String ip = gis.getString("ip");
                            if (ip == null || ip.isEmpty()) {
                                return;
                            }

                            // 使用 IP 转换为省份
                            String province = IpUtils.getProvince(ip);
                            if (province == null || province.isEmpty()) {
                                province = "未知地区";
                            }

                            // 处理时间戳
                            long ts = obj.getLongValue("ts");
                            int len = String.valueOf(ts).length();
                            if (len == 10) ts *= 1000L;
                            else if (len == 16) ts /= 1000L;

                            String date = dateFormat.format(new Date(ts));

                            // 输出：省份、日期、计数（每次访问计数为1）
                            out.collect(Tuple3.of(province, date, 1L));

                            System.out.println("📍 IP解析: " + ip + " -> " + province + " | 日期: " + date);

                        } catch (Exception e) {
                            System.err.println("解析日志错误: " + e.getMessage());
                        }
                    }
                })
                .returns(Types.TUPLE(Types.STRING, Types.STRING, Types.LONG));

        // 3️⃣ 按【省份 + 日期】分组
        KeyedStream<Tuple3<String, String, Long>, String> keyed = provinceDateCountDs
                .keyBy(t -> t.f0 + "_" + t.f1);

        // 4️⃣ 统计每个地区每天的访问值
        SingleOutputStreamOperator<String> provinceDailyStream = keyed.process(
                new KeyedProcessFunction<String, Tuple3<String, String, Long>, String>() {
                    private transient MapState<String, Long> dailyCountState;

                    @Override
                    public void open(Configuration parameters) {
                        MapStateDescriptor<String, Long> desc =
                                new MapStateDescriptor<>("daily_counts", Types.STRING, Types.LONG);
                        dailyCountState = getRuntimeContext().getMapState(desc);
                    }

                    @Override
                    public void processElement(Tuple3<String, String, Long> value,
                                               Context ctx, Collector<String> out) throws Exception {
                        String province = value.f0;
                        String date = value.f1;
                        String key = province + "_" + date;

                        // 更新该省份该日期的累计访问量
                        Long currentCount = dailyCountState.get(key);
                        if (currentCount == null) currentCount = 0L;
                        long newCount = currentCount + 1;
                        dailyCountState.put(key, newCount);

                        // 输出当前计数
                        JSONObject result = new JSONObject();
                        result.put("province", province);
                        result.put("log_date", date);
                        result.put("daily_visits", newCount);
                        result.put("update_time", new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date()));

                        out.collect(result.toJSONString());

                        System.out.println("📊 地区统计更新: " + province + " | " + date + " | 访问量: " + newCount);
                    }
                });

        // 5️⃣ 输出到控制台
        provinceDailyStream.print().name("地区每日访问统计");

        // 6️⃣ 写入Doris
        provinceDailyStream.addSink(
                JdbcSink.sink(
                        "INSERT INTO " + DORIS_TABLE + " (province, log_date, daily_visits, update_time) " +
                                "VALUES (?, ?, ?, ?)",
                        (statement, jsonStr) -> {
                            try {
                                JSONObject obj = JSON.parseObject(jsonStr);

                                String province = obj.getString("province");
                                String logDate = obj.getString("log_date");
                                long dailyVisits = obj.getLongValue("daily_visits");
                                String updateTime = obj.getString("update_time");

                                // 设置INSERT参数
                                statement.setString(1, province);
                                statement.setDate(2, java.sql.Date.valueOf(logDate));
                                statement.setLong(3, dailyVisits);
                                statement.setString(4, updateTime);

                                System.out.println("💾 保存到Doris: " + province + " | " + logDate + " | 访问量: " + dailyVisits);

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
        ).name("Doris Province Sink").setParallelism(1);

        System.out.println("🚀 Starting Flink Province Visit Statistics job with Doris output...");
        env.execute("各地区每日访问量统计（写入Doris）");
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
     * 创建 Doris 省份访问统计表
     */
    private static void createDorisTableIfNotExists() {
        String url = "jdbc:mysql://" + DORIS_FE_NODES + "/" + DORIS_DATABASE +
                "?useUnicode=true&characterEncoding=utf-8&useSSL=false&serverTimezone=Asia/Shanghai";

        String createTableSQL = "CREATE TABLE IF NOT EXISTS " + DORIS_TABLE + " (\n" +
                "    province VARCHAR(50),\n" +
                "    log_date DATE,\n" +
                "    daily_visits BIGINT,\n" +
                "    update_time DATETIME\n" +
                ") ENGINE=OLAP\n" +
                "UNIQUE KEY(province, log_date)\n" +
                "DISTRIBUTED BY HASH(province, log_date) BUCKETS 8\n" +
                "PROPERTIES (\n" +
                "    \"replication_num\" = \"1\",\n" +
                "    \"enable_unique_key_merge_on_write\" = \"true\"\n" +
                ")";

        System.out.println("🔨 Creating Doris province visits table if not exists...");

        try (Connection connection = DriverManager.getConnection(url, DORIS_USERNAME, DORIS_PASSWORD);
             java.sql.Statement statement = connection.createStatement()) {

            boolean result = statement.execute(createTableSQL);
            System.out.println("✅ Doris province visits table creation executed successfully!");

        } catch (Exception e) {
            System.err.println("❌ Doris table creation failed: " + e.getMessage());
        }
    }
}