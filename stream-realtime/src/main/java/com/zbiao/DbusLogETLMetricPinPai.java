package com.zbiao;

import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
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
import java.util.*;
import java.util.concurrent.TimeUnit;


//5. 历史天 + 当天 用户设备的统计(ios & anzhuo (子类品牌(版本))) 下钻 (饼图 & 玫瑰图)


public class DbusLogETLMetricPinPai {

    private static final String KAFKA_BOTSTRAP_SERVERS = "172.23.14.62:9092";
    private static final String KAFKA_LOG_TOPIC = "realtime_v3_logs";

    // Doris 配置
    private static final String DORIS_FE_NODES = "172.23.14.62:9030";
    private static final String DORIS_DATABASE = "log_analysis";
    private static final String DORIS_USERNAME = "root";
    private static final String DORIS_PASSWORD = "";
    private static final String DORIS_TABLE = "user_device_analysis"; // 用户设备分析表

    public static void main(String[] args) throws Exception {
        System.setProperty("HADOOP_USER_NAME","root");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 1. 测试 Doris 连接
        if (!testDorisConnection()) {
            System.err.println("❌ Doris 连接测试失败");
            return;
        }

        // 创建 Doris 表（如果不存在）
        createDorisTableIfNotExists();

        // 简化配置以避免版本冲突
        env.setParallelism(2);
        env.setRestartStrategy(RestartStrategies.noRestart());

        // 1️⃣ 读取 Kafka 数据
        DataStreamSource<String> originKafkaLogDs = env.fromSource(
                KafkaUtils.buildKafkaSecureSource(KAFKA_BOTSTRAP_SERVERS, KAFKA_LOG_TOPIC, new Date().toString(), OffsetsInitializer.earliest()),
                WaterMarkUtils.publicAssignWatermarkStrategy("ts", 5L),
                "_log_kafka_source_realtime_v3_logs"
        );

        // 2️⃣ 用户设备统计分析
        SingleOutputStreamOperator<String> deviceAnalysisStream = originKafkaLogDs
                .keyBy(json -> {
                    try {
                        JSONObject obj = JSON.parseObject(json);
                        String userId = obj.getString("user_id");
                        return userId != null ? userId : "unknown";
                    } catch (Exception e) {
                        return "unknown";
                    }
                })
                .process(new UserDeviceAnalyzer());

        // 3️⃣ 输出到控制台
        deviceAnalysisStream.print().name("用户设备统计分析");

        // 4️⃣ 🔥 新增：写入Doris
        deviceAnalysisStream.addSink(
                JdbcSink.sink(
                        "INSERT INTO " + DORIS_TABLE + " (user_id, analysis_date, total_historical_visits, historical_visit_days, " +
                                "daily_visits, most_used_platform, most_used_brand, most_used_version, most_used_device_model, " +
                                "unique_platforms, unique_brands, unique_device_models, all_time_most_used_platform, " +
                                "all_time_most_used_brand, all_time_most_used_version, total_unique_platforms_used, " +
                                "total_unique_brands_used, total_unique_versions_used, update_time) " +
                                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (statement, jsonStr) -> {
                            try {
                                JSONObject obj = JSON.parseObject(jsonStr);

                                String userId = obj.getString("user_id");
                                String analysisDate = obj.getString("analysis_date");

                                // 历史指标
                                JSONObject historicalMetrics = obj.getJSONObject("historical_device_metrics");
                                int totalHistoricalVisits = historicalMetrics.getIntValue("total_historical_visits");
                                int historicalVisitDays = historicalMetrics.getIntValue("historical_visit_days");

                                // 当日指标
                                JSONObject dailyMetrics = obj.getJSONObject("daily_device_metrics");
                                int dailyVisits = dailyMetrics.getIntValue("daily_visits");
                                String mostUsedPlatform = dailyMetrics.getString("most_used_platform");
                                String mostUsedBrand = dailyMetrics.getString("most_used_brand");
                                String mostUsedVersion = dailyMetrics.getString("most_used_version");
                                String mostUsedDeviceModel = dailyMetrics.getString("most_used_device_model");
                                int uniquePlatforms = dailyMetrics.getIntValue("unique_platforms");
                                int uniqueBrands = dailyMetrics.getIntValue("unique_brands");
                                int uniqueDeviceModels = dailyMetrics.getIntValue("unique_device_models");

                                // 全时段行为分析
                                JSONObject allTimeBehavior = historicalMetrics.getJSONObject("all_time_device_behavior");
                                String allTimeMostUsedPlatform = allTimeBehavior.getString("all_time_most_used_platform");
                                String allTimeMostUsedBrand = allTimeBehavior.getString("all_time_most_used_brand");
                                String allTimeMostUsedVersion = allTimeBehavior.getString("all_time_most_used_version");
                                int totalUniquePlatformsUsed = allTimeBehavior.getIntValue("total_unique_platforms_used");
                                int totalUniqueBrandsUsed = allTimeBehavior.getIntValue("total_unique_brands_used");
                                int totalUniqueVersionsUsed = allTimeBehavior.getIntValue("total_unique_versions_used");

                                String updateTime = obj.getString("update_time");

                                // 设置INSERT参数
                                statement.setString(1, userId);
                                statement.setString(2, analysisDate);
                                statement.setInt(3, totalHistoricalVisits);
                                statement.setInt(4, historicalVisitDays);
                                statement.setInt(5, dailyVisits);
                                statement.setString(6, mostUsedPlatform);
                                statement.setString(7, mostUsedBrand);
                                statement.setString(8, mostUsedVersion);
                                statement.setString(9, mostUsedDeviceModel);
                                statement.setInt(10, uniquePlatforms);
                                statement.setInt(11, uniqueBrands);
                                statement.setInt(12, uniqueDeviceModels);
                                statement.setString(13, allTimeMostUsedPlatform);
                                statement.setString(14, allTimeMostUsedBrand);
                                statement.setString(15, allTimeMostUsedVersion);
                                statement.setInt(16, totalUniquePlatformsUsed);
                                statement.setInt(17, totalUniqueBrandsUsed);
                                statement.setInt(18, totalUniqueVersionsUsed);
                                statement.setString(19, updateTime);

                                System.out.println("💾 保存用户设备分析到Doris: " + userId + " | " + analysisDate + " | 平台: " + mostUsedPlatform);

                            } catch (Exception e) {
                                System.err.println("❌ Sink Error: " + e.getMessage());
                                System.err.println("Problematic JSON: " + jsonStr);
                                e.printStackTrace();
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
        ).name("Doris Device Analysis Sink").setParallelism(1);

        System.out.println("🚀 Starting Flink User Device Analysis job with Doris output...");
        env.execute("用户设备统计分析（写入Doris）");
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
     * 创建 Doris 用户设备分析表
     */
    private static void createDorisTableIfNotExists() {
        String url = "jdbc:mysql://" + DORIS_FE_NODES + "/" + DORIS_DATABASE +
                "?useUnicode=true&characterEncoding=utf-8&useSSL=false&serverTimezone=Asia/Shanghai";

        String createTableSQL = "CREATE TABLE IF NOT EXISTS " + DORIS_TABLE + " (\n" +
                "    user_id VARCHAR(100),\n" +
                "    analysis_date DATE,\n" +
                "    total_historical_visits BIGINT,\n" +
                "    historical_visit_days INT,\n" +
                "    daily_visits INT,\n" +
                "    most_used_platform VARCHAR(50),\n" +
                "    most_used_brand VARCHAR(50),\n" +
                "    most_used_version VARCHAR(50),\n" +
                "    most_used_device_model VARCHAR(100),\n" +
                "    unique_platforms INT,\n" +
                "    unique_brands INT,\n" +
                "    unique_device_models INT,\n" +
                "    all_time_most_used_platform VARCHAR(50),\n" +
                "    all_time_most_used_brand VARCHAR(50),\n" +
                "    all_time_most_used_version VARCHAR(50),\n" +
                "    total_unique_platforms_used INT,\n" +
                "    total_unique_brands_used INT,\n" +
                "    total_unique_versions_used INT,\n" +
                "    update_time DATETIME\n" +
                ") ENGINE=OLAP\n" +
                "UNIQUE KEY(user_id, analysis_date)\n" +
                "DISTRIBUTED BY HASH(user_id, analysis_date) BUCKETS 8\n" +
                "PROPERTIES (\n" +
                "    \"replication_num\" = \"1\",\n" +
                "    \"enable_unique_key_merge_on_write\" = \"true\"\n" +
                ")";

        System.out.println("🔨 Creating Doris user device analysis table if not exists...");

        try (Connection connection = DriverManager.getConnection(url, DORIS_USERNAME, DORIS_PASSWORD);
             java.sql.Statement statement = connection.createStatement()) {

            boolean result = statement.execute(createTableSQL);
            System.out.println("✅ Doris user device analysis table creation executed successfully!");

        } catch (Exception e) {
            System.err.println("❌ Doris table creation failed: " + e.getMessage());
        }
    }

    /**
     * 用户设备分析器 - 历史天 + 当天设备统计
     */
    private static class UserDeviceAnalyzer extends KeyedProcessFunction<String, String, String> {
        private transient MapState<String, DailyDeviceMetrics> dailyDeviceState;
        private transient ValueState<Integer> totalHistoricalVisitsState;
        private transient ValueState<Integer> historicalVisitDaysState;
        private transient MapState<String, Integer> allTimeDeviceStatsState;
        private transient MapState<String, Integer> allTimeBrandStatsState;
        private transient MapState<String, Integer> allTimeVersionStatsState;

        @Override
        public void open(Configuration parameters) {
            MapStateDescriptor<String, DailyDeviceMetrics> dailyDesc =
                    new MapStateDescriptor<>("daily_device_state", String.class, DailyDeviceMetrics.class);
            dailyDeviceState = getRuntimeContext().getMapState(dailyDesc);

            ValueStateDescriptor<Integer> totalDesc =
                    new ValueStateDescriptor<>("total_historical_visits", Integer.class);
            totalHistoricalVisitsState = getRuntimeContext().getState(totalDesc);

            ValueStateDescriptor<Integer> daysDesc =
                    new ValueStateDescriptor<>("historical_visit_days", Integer.class);
            historicalVisitDaysState = getRuntimeContext().getState(daysDesc);

            MapStateDescriptor<String, Integer> allTimeDeviceDesc =
                    new MapStateDescriptor<>("all_time_device_stats", String.class, Integer.class);
            allTimeDeviceStatsState = getRuntimeContext().getMapState(allTimeDeviceDesc);

            MapStateDescriptor<String, Integer> allTimeBrandDesc =
                    new MapStateDescriptor<>("all_time_brand_stats", String.class, Integer.class);
            allTimeBrandStatsState = getRuntimeContext().getMapState(allTimeBrandDesc);

            MapStateDescriptor<String, Integer> allTimeVersionDesc =
                    new MapStateDescriptor<>("all_time_version_stats", String.class, Integer.class);
            allTimeVersionStatsState = getRuntimeContext().getMapState(allTimeVersionDesc);
        }

        @Override
        public void processElement(String json, Context ctx, Collector<String> out) throws Exception {
            try {
                JSONObject obj = JSON.parseObject(json);
                String userId = ctx.getCurrentKey();

                if ("unknown".equals(userId)) return;

                // 处理时间戳
                long ts = obj.getLongValue("ts");
                int len = String.valueOf(ts).length();
                if (len == 10) ts *= 1000L;
                else if (len == 16) ts /= 1000L;

                String date = new SimpleDateFormat("yyyy-MM-dd").format(new Date(ts));

                // 获取设备信息
                JSONObject device = obj.getJSONObject("device");
                if (device == null) return;

                String platform = device.getString("plat"); // ios / android
                String brand = device.getString("brand");   // 品牌：honor、huawei、xiaomi等
                String platformVersion = device.getString("platv"); // 系统版本：13、14等
                String softwareVersion = device.getString("softv"); // 软件版本
                String deviceModel = device.getString("device"); // 设备型号

                // 处理空值
                if (platform == null) platform = "unknown";
                if (brand == null) brand = "unknown";
                if (platformVersion == null) platformVersion = "unknown";
                if (deviceModel == null) deviceModel = "unknown";

                // 更新设备统计
                updateDeviceMetrics(date, platform, brand, platformVersion, softwareVersion, deviceModel);

                // 每10条记录输出一次
                Integer totalVisits = totalHistoricalVisitsState.value();
                if (totalVisits != null && totalVisits % 10 == 0) {
                    JSONObject result = calculateDeviceAnalysis(userId, date);
                    out.collect(result.toJSONString());
                }

            } catch (Exception e) {
                System.err.println("设备分析错误: " + e.getMessage());
            }
        }

        private void updateDeviceMetrics(String date, String platform, String brand,
                                         String platformVersion, String softwareVersion, String deviceModel) throws Exception {
            // 获取或创建当日设备指标
            DailyDeviceMetrics dailyMetrics = dailyDeviceState.get(date);
            if (dailyMetrics == null) {
                dailyMetrics = new DailyDeviceMetrics();
                dailyMetrics.date = date;
            }

            // 更新当日设备统计
            dailyMetrics.dailyVisits++;

            // 平台统计
            dailyMetrics.platformCounts.put(platform, dailyMetrics.platformCounts.getOrDefault(platform, 0) + 1);

            // 品牌统计
            dailyMetrics.brandCounts.put(brand, dailyMetrics.brandCounts.getOrDefault(brand, 0) + 1);

            // 版本统计
            String versionKey = platform + "_" + platformVersion;
            dailyMetrics.versionCounts.put(versionKey, dailyMetrics.versionCounts.getOrDefault(versionKey, 0) + 1);

            // 设备型号统计
            dailyMetrics.deviceModelCounts.put(deviceModel, dailyMetrics.deviceModelCounts.getOrDefault(deviceModel, 0) + 1);

            dailyDeviceState.put(date, dailyMetrics);

            // 更新历史总指标
            Integer totalVisits = totalHistoricalVisitsState.value();
            if (totalVisits == null) totalVisits = 0;
            totalHistoricalVisitsState.update(totalVisits + 1);

            // 更新访问天数
            int visitDays = 0;
            for (String storedDate : dailyDeviceState.keys()) {
                visitDays++;
            }
            historicalVisitDaysState.update(visitDays);

            // 更新全时段设备统计
            updateAllTimeStats(platform, brand, platformVersion);
        }

        private void updateAllTimeStats(String platform, String brand, String platformVersion) throws Exception {
            // 全时段平台统计
            Integer platformCount = allTimeDeviceStatsState.get(platform);
            if (platformCount == null) platformCount = 0;
            allTimeDeviceStatsState.put(platform, platformCount + 1);

            // 全时段品牌统计
            Integer brandCount = allTimeBrandStatsState.get(brand);
            if (brandCount == null) brandCount = 0;
            allTimeBrandStatsState.put(brand, brandCount + 1);

            // 全时段版本统计
            String versionKey = platform + "_" + platformVersion;
            Integer versionCount = allTimeVersionStatsState.get(versionKey);
            if (versionCount == null) versionCount = 0;
            allTimeVersionStatsState.put(versionKey, versionCount + 1);
        }

        private JSONObject calculateDeviceAnalysis(String userId, String currentDate) throws Exception {
            JSONObject result = new JSONObject();
            result.put("user_id", userId);
            result.put("analysis_date", currentDate);
            result.put("update_time", new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date()));

            // 📱 当日设备指标
            DailyDeviceMetrics todayMetrics = dailyDeviceState.get(currentDate);
            JSONObject dailyMetrics = new JSONObject();
            if (todayMetrics != null) {
                dailyMetrics.put("daily_visits", todayMetrics.dailyVisits);
                dailyMetrics.put("most_used_platform", getMostFrequentKey(todayMetrics.platformCounts));
                dailyMetrics.put("most_used_brand", getMostFrequentKey(todayMetrics.brandCounts));
                dailyMetrics.put("most_used_version", getMostFrequentKey(todayMetrics.versionCounts));
                dailyMetrics.put("most_used_device_model", getMostFrequentKey(todayMetrics.deviceModelCounts));
                dailyMetrics.put("unique_platforms", todayMetrics.platformCounts.size());
                dailyMetrics.put("unique_brands", todayMetrics.brandCounts.size());
                dailyMetrics.put("unique_device_models", todayMetrics.deviceModelCounts.size());
            } else {
                dailyMetrics.put("daily_visits", 0);
                dailyMetrics.put("most_used_platform", "unknown");
                dailyMetrics.put("most_used_brand", "unknown");
                dailyMetrics.put("most_used_version", "unknown");
                dailyMetrics.put("most_used_device_model", "unknown");
                dailyMetrics.put("unique_platforms", 0);
                dailyMetrics.put("unique_brands", 0);
                dailyMetrics.put("unique_device_models", 0);
            }

            // 📊 历史设备指标
            JSONObject historicalMetrics = new JSONObject();
            Integer totalVisits = totalHistoricalVisitsState.value();
            historicalMetrics.put("total_historical_visits", totalVisits != null ? totalVisits : 0);

            Integer visitDays = historicalVisitDaysState.value();
            historicalMetrics.put("historical_visit_days", visitDays != null ? visitDays : 0);

            // 全时段设备行为分析
            JSONObject allTimeDeviceBehavior = new JSONObject();
            allTimeDeviceBehavior.put("all_time_most_used_platform", getMostFrequentFromMapState(allTimeDeviceStatsState));
            allTimeDeviceBehavior.put("all_time_most_used_brand", getMostFrequentFromMapState(allTimeBrandStatsState));
            allTimeDeviceBehavior.put("all_time_most_used_version", getMostFrequentFromMapState(allTimeVersionStatsState));
            allTimeDeviceBehavior.put("total_unique_platforms_used", getKeyCount(allTimeDeviceStatsState));
            allTimeDeviceBehavior.put("total_unique_brands_used", getKeyCount(allTimeBrandStatsState));
            allTimeDeviceBehavior.put("total_unique_versions_used", getKeyCount(allTimeVersionStatsState));

            historicalMetrics.put("all_time_device_behavior", allTimeDeviceBehavior);

            result.put("daily_device_metrics", dailyMetrics);
            result.put("historical_device_metrics", historicalMetrics);

            return result;
        }

        // 辅助方法
        private String getMostFrequentKey(Map<String, Integer> map) {
            return map.entrySet().stream()
                    .max(Map.Entry.comparingByValue())
                    .map(Map.Entry::getKey)
                    .orElse("unknown");
        }

        private String getMostFrequentFromMapState(MapState<String, Integer> mapState) throws Exception {
            String mostFrequent = "unknown";
            int maxCount = 0;
            for (String key : mapState.keys()) {
                Integer count = mapState.get(key);
                if (count != null && count > maxCount) {
                    maxCount = count;
                    mostFrequent = key;
                }
            }
            return mostFrequent;
        }

        private int getKeyCount(MapState<String, Integer> mapState) throws Exception {
            int count = 0;
            for (String key : mapState.keys()) {
                count++;
            }
            return count;
        }

        // 每日设备指标类
        private static class DailyDeviceMetrics {
            String date;
            int dailyVisits = 0;
            Map<String, Integer> platformCounts = new HashMap<>();      // 平台统计：ios, android
            Map<String, Integer> brandCounts = new HashMap<>();         // 品牌统计：honor, huawei, xiaomi等
            Map<String, Integer> versionCounts = new HashMap<>();       // 版本统计：ios_13, android_12等
            Map<String, Integer> deviceModelCounts = new HashMap<>();   // 设备型号统计
        }
    }
}