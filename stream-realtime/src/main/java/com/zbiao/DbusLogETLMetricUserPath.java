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
import utils.IpUtils;
import utils.KafkaUtils;
import utils.WaterMarkUtils;

import java.sql.Connection;
import java.sql.DriverManager;
import java.text.SimpleDateFormat;
import java.util.*;
import java.util.concurrent.TimeUnit;


//4. 历史天 + 当天 路径分析

public class DbusLogETLMetricUserPath {

    private static final String KAFKA_BOTSTRAP_SERVERS = "172.23.14.62:9092";
    private static final String KAFKA_LOG_TOPIC = "realtime_v3_logs";

    // Doris 配置
    private static final String DORIS_FE_NODES = "172.23.14.62:9030";
    private static final String DORIS_DATABASE = "log_analysis";
    private static final String DORIS_USERNAME = "root";
    private static final String DORIS_PASSWORD = "";
    private static final String DORIS_TABLE = "user_path_analysis"; // 用户路径分析表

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

        // 2️⃣ 增强版本：包含完整的历史天 + 当天路径分析指标
        SingleOutputStreamOperator<String> pathAnalysisStream = originKafkaLogDs
                .keyBy(json -> {
                    try {
                        JSONObject obj = JSON.parseObject(json);
                        String userId = obj.getString("user_id");
                        return userId != null ? userId : "unknown";
                    } catch (Exception e) {
                        return "unknown";
                    }
                })
                .process(new EnhancedPathAnalyzer());

        // 3️⃣ 输出到控制台
        pathAnalysisStream.print().name("用户路径分析指标(增强版)");

        // 4️⃣ 🔥 新增：写入Doris
        pathAnalysisStream.addSink(
                JdbcSink.sink(
                        "INSERT INTO " + DORIS_TABLE + " (user_id, analysis_date, total_historical_visits, historical_visit_days, " +
                                "avg_daily_visits, user_lifetime_days, activity_rate_percent, daily_visits, most_visited_page, " +
                                "unique_pages, daily_active_duration_minutes, all_time_most_visited_page, all_time_most_frequent_province, " +
                                "total_unique_pages_visited, total_provinces_visited, update_time) " +
                                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (statement, jsonStr) -> {
                            try {
                                JSONObject obj = JSON.parseObject(jsonStr);

                                String userId = obj.getString("user_id");
                                String analysisDate = obj.getString("analysis_date");

                                // 历史指标
                                JSONObject historicalMetrics = obj.getJSONObject("historical_metrics");
                                int totalHistoricalVisits = historicalMetrics.getIntValue("total_historical_visits");
                                int historicalVisitDays = historicalMetrics.getIntValue("historical_visit_days");
                                String avgDailyVisits = historicalMetrics.getString("avg_daily_visits");
                                int userLifetimeDays = historicalMetrics.getIntValue("user_lifetime_days");
                                String activityRatePercent = historicalMetrics.getString("activity_rate_percent");

                                // 当日指标
                                JSONObject dailyMetrics = obj.getJSONObject("daily_metrics");
                                int dailyVisits = dailyMetrics.getIntValue("daily_visits");
                                String mostVisitedPage = dailyMetrics.getString("most_visited_page");
                                int uniquePages = dailyMetrics.getIntValue("unique_pages");
                                int dailyActiveDurationMinutes = dailyMetrics.getIntValue("daily_active_duration_minutes");

                                // 全时段行为分析
                                JSONObject allTimeBehavior = historicalMetrics.getJSONObject("all_time_behavior");
                                String allTimeMostVisitedPage = allTimeBehavior.getString("all_time_most_visited_page");
                                String allTimeMostFrequentProvince = allTimeBehavior.getString("all_time_most_frequent_province");
                                int totalUniquePagesVisited = allTimeBehavior.getIntValue("total_unique_pages_visited");
                                int totalProvincesVisited = allTimeBehavior.getIntValue("total_provinces_visited");

                                String updateTime = obj.getString("update_time");

                                // 设置INSERT参数
                                statement.setString(1, userId);
                                statement.setString(2, analysisDate);
                                statement.setInt(3, totalHistoricalVisits);
                                statement.setInt(4, historicalVisitDays);
                                statement.setString(5, avgDailyVisits);
                                statement.setInt(6, userLifetimeDays);
                                statement.setString(7, activityRatePercent);
                                statement.setInt(8, dailyVisits);
                                statement.setString(9, mostVisitedPage);
                                statement.setInt(10, uniquePages);
                                statement.setInt(11, dailyActiveDurationMinutes);
                                statement.setString(12, allTimeMostVisitedPage);
                                statement.setString(13, allTimeMostFrequentProvince);
                                statement.setInt(14, totalUniquePagesVisited);
                                statement.setInt(15, totalProvincesVisited);
                                statement.setString(16, updateTime);

                                System.out.println("💾 保存用户路径分析到Doris: " + userId + " | " + analysisDate + " | 总访问: " + totalHistoricalVisits);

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
        ).name("Doris User Path Sink").setParallelism(1);

        System.out.println("🚀 Starting Flink User Path Analysis job with Doris output...");
        env.execute("用户路径分析指标（写入Doris）");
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
     * 创建 Doris 用户路径分析表
     */
    private static void createDorisTableIfNotExists() {
        String url = "jdbc:mysql://" + DORIS_FE_NODES + "/" + DORIS_DATABASE +
                "?useUnicode=true&characterEncoding=utf-8&useSSL=false&serverTimezone=Asia/Shanghai";

        String createTableSQL = "CREATE TABLE IF NOT EXISTS " + DORIS_TABLE + " (\n" +
                "    user_id VARCHAR(100),\n" +
                "    analysis_date DATE,\n" +
                "    total_historical_visits BIGINT,\n" +
                "    historical_visit_days INT,\n" +
                "    avg_daily_visits VARCHAR(20),\n" +
                "    user_lifetime_days INT,\n" +
                "    activity_rate_percent VARCHAR(20),\n" +
                "    daily_visits INT,\n" +
                "    most_visited_page VARCHAR(100),\n" +
                "    unique_pages INT,\n" +
                "    daily_active_duration_minutes INT,\n" +
                "    all_time_most_visited_page VARCHAR(100),\n" +
                "    all_time_most_frequent_province VARCHAR(50),\n" +
                "    total_unique_pages_visited INT,\n" +
                "    total_provinces_visited INT,\n" +
                "    update_time DATETIME\n" +
                ") ENGINE=OLAP\n" +
                "UNIQUE KEY(user_id, analysis_date)\n" +
                "DISTRIBUTED BY HASH(user_id, analysis_date) BUCKETS 8\n" +
                "PROPERTIES (\n" +
                "    \"replication_num\" = \"1\",\n" +
                "    \"enable_unique_key_merge_on_write\" = \"true\"\n" +
                ")";

        System.out.println("🔨 Creating Doris user path analysis table if not exists...");

        try (Connection connection = DriverManager.getConnection(url, DORIS_USERNAME, DORIS_PASSWORD);
             java.sql.Statement statement = connection.createStatement()) {

            boolean result = statement.execute(createTableSQL);
            System.out.println("✅ Doris user path analysis table creation executed successfully!");

        } catch (Exception e) {
            System.err.println("❌ Doris table creation failed: " + e.getMessage());
        }
    }

    /**
     * 增强版本路径分析器 - 完整的历史天 + 当天分析指标
     */
    private static class EnhancedPathAnalyzer extends KeyedProcessFunction<String, String, String> {
        private transient MapState<String, DailyMetrics> dailyMetricsState;
        private transient ValueState<Integer> totalHistoricalVisitsState;
        private transient ValueState<Integer> historicalVisitDaysState;
        private transient ValueState<Long> firstVisitTimeState;
        private transient ValueState<Long> lastVisitTimeState;
        private transient MapState<String, Integer> allTimePageCountsState;
        private transient MapState<String, Integer> allTimeProvinceCountsState;
        private transient MapState<String, Boolean> visitedDatesState;

        @Override
        public void open(Configuration parameters) {
            MapStateDescriptor<String, DailyMetrics> dailyDesc =
                    new MapStateDescriptor<>("daily_metrics_state", String.class, DailyMetrics.class);
            dailyMetricsState = getRuntimeContext().getMapState(dailyDesc);

            ValueStateDescriptor<Integer> totalDesc =
                    new ValueStateDescriptor<>("total_historical_visits", Integer.class);
            totalHistoricalVisitsState = getRuntimeContext().getState(totalDesc);

            ValueStateDescriptor<Integer> daysDesc =
                    new ValueStateDescriptor<>("historical_visit_days", Integer.class);
            historicalVisitDaysState = getRuntimeContext().getState(daysDesc);

            ValueStateDescriptor<Long> firstTimeDesc =
                    new ValueStateDescriptor<>("first_visit_time", Long.class);
            firstVisitTimeState = getRuntimeContext().getState(firstTimeDesc);

            ValueStateDescriptor<Long> lastTimeDesc =
                    new ValueStateDescriptor<>("last_visit_time", Long.class);
            lastVisitTimeState = getRuntimeContext().getState(lastTimeDesc);

            MapStateDescriptor<String, Integer> allTimePageDesc =
                    new MapStateDescriptor<>("all_time_page_counts", String.class, Integer.class);
            allTimePageCountsState = getRuntimeContext().getMapState(allTimePageDesc);

            MapStateDescriptor<String, Integer> allTimeProvinceDesc =
                    new MapStateDescriptor<>("all_time_province_counts", String.class, Integer.class);
            allTimeProvinceCountsState = getRuntimeContext().getMapState(allTimeProvinceDesc);

            MapStateDescriptor<String, Boolean> visitedDatesDesc =
                    new MapStateDescriptor<>("visited_dates_state", String.class, Boolean.class);
            visitedDatesState = getRuntimeContext().getMapState(visitedDatesDesc);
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

                // 获取页面信息
                String pageType = getEnhancedPageType(obj.getString("opa"), obj.getString("log_type"));
                String productId = obj.getString("product_id");

                // 获取省份
                String province = "未知地区";
                JSONObject gis = obj.getJSONObject("gis");
                if (gis != null) {
                    String ip = gis.getString("ip");
                    if (ip != null && !ip.isEmpty()) {
                        province = IpUtils.getProvince(ip);
                    }
                }

                // 更新所有指标
                updateAllMetrics(date, pageType, province, productId, ts);

                // 每5条记录输出一次分析结果
                Integer totalVisits = totalHistoricalVisitsState.value();
                if (totalVisits != null && totalVisits % 5 == 0) {
                    JSONObject result = calculateEnhancedAnalysis(userId, date);
                    out.collect(result.toJSONString());
                }

            } catch (Exception e) {
                System.err.println("增强版本分析错误: " + e.getMessage());
                e.printStackTrace();
            }
        }

        private void updateAllMetrics(String date, String pageType, String province, String productId, long timestamp) throws Exception {
            // 更新首次和最后访问时间
            Long firstVisit = firstVisitTimeState.value();
            if (firstVisit == null || timestamp < firstVisit) {
                firstVisitTimeState.update(timestamp);
            }
            Long lastVisit = lastVisitTimeState.value();
            if (lastVisit == null || timestamp > lastVisit) {
                lastVisitTimeState.update(timestamp);
            }

            // 获取或创建当日指标
            DailyMetrics dailyMetrics = dailyMetricsState.get(date);
            if (dailyMetrics == null) {
                dailyMetrics = new DailyMetrics();
                dailyMetrics.date = date;

                // 只有当新日期出现时才增加访问天数
                Boolean hasVisited = visitedDatesState.get(date);
                if (hasVisited == null) {
                    Integer currentVisitDays = historicalVisitDaysState.value();
                    if (currentVisitDays == null) currentVisitDays = 0;
                    historicalVisitDaysState.update(currentVisitDays + 1);
                    visitedDatesState.put(date, true);
                }
            }

            // 更新当日指标
            dailyMetrics.dailyVisits++;
            dailyMetrics.pageCounts.put(pageType, dailyMetrics.pageCounts.getOrDefault(pageType, 0) + 1);
            dailyMetrics.provinceCounts.put(province, dailyMetrics.provinceCounts.getOrDefault(province, 0) + 1);

            // 记录访问时间段
            if (dailyMetrics.firstVisitTime == 0 || timestamp < dailyMetrics.firstVisitTime) {
                dailyMetrics.firstVisitTime = timestamp;
            }
            if (timestamp > dailyMetrics.lastVisitTime) {
                dailyMetrics.lastVisitTime = timestamp;
            }

            dailyMetricsState.put(date, dailyMetrics);

            // 更新历史总指标
            Integer totalVisits = totalHistoricalVisitsState.value();
            if (totalVisits == null) totalVisits = 0;
            totalHistoricalVisitsState.update(totalVisits + 1);

            // 更新全时段页面统计
            Integer allTimePageCount = allTimePageCountsState.get(pageType);
            if (allTimePageCount == null) allTimePageCount = 0;
            allTimePageCountsState.put(pageType, allTimePageCount + 1);

            // 更新全时段省份统计
            Integer allTimeProvinceCount = allTimeProvinceCountsState.get(province);
            if (allTimeProvinceCount == null) allTimeProvinceCount = 0;
            allTimeProvinceCountsState.put(province, allTimeProvinceCount + 1);
        }

        private JSONObject calculateEnhancedAnalysis(String userId, String currentDate) throws Exception {
            JSONObject result = new JSONObject();
            result.put("user_id", userId);
            result.put("analysis_date", currentDate);
            result.put("update_time", new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date()));

            // 当日指标
            DailyMetrics todayMetrics = dailyMetricsState.get(currentDate);
            JSONObject dailyMetrics = new JSONObject();
            if (todayMetrics != null) {
                dailyMetrics.put("daily_visits", todayMetrics.dailyVisits);
                String mostVisitedPage = calculateMostFrequent(todayMetrics.pageCounts);
                dailyMetrics.put("most_visited_page", mostVisitedPage);
                dailyMetrics.put("unique_pages", todayMetrics.pageCounts.size());

                if (todayMetrics.firstVisitTime > 0 && todayMetrics.lastVisitTime > todayMetrics.firstVisitTime) {
                    long dailyDuration = todayMetrics.lastVisitTime - todayMetrics.firstVisitTime;
                    dailyMetrics.put("daily_active_duration_minutes", dailyDuration / (1000 * 60));
                } else {
                    dailyMetrics.put("daily_active_duration_minutes", 0);
                }
            } else {
                dailyMetrics.put("daily_visits", 0);
                dailyMetrics.put("most_visited_page", "unknown");
                dailyMetrics.put("unique_pages", 0);
                dailyMetrics.put("daily_active_duration_minutes", 0);
            }

            // 历史指标
            JSONObject historicalMetrics = new JSONObject();
            Integer totalVisits = totalHistoricalVisitsState.value();
            historicalMetrics.put("total_historical_visits", totalVisits != null ? totalVisits : 0);

            Integer visitDays = historicalVisitDaysState.value();
            historicalMetrics.put("historical_visit_days", visitDays != null ? visitDays : 0);

            // 计算平均每日访问量
            if (visitDays != null && visitDays > 0 && totalVisits != null) {
                historicalMetrics.put("avg_daily_visits", String.format("%.1f", (double) totalVisits / visitDays));
            } else {
                historicalMetrics.put("avg_daily_visits", "0.0");
            }

            // 用户生命周期分析
            Long firstVisit = firstVisitTimeState.value();
            Long lastVisit = lastVisitTimeState.value();
            if (firstVisit != null && lastVisit != null && lastVisit > firstVisit) {
                long userLifetimeMillis = lastVisit - firstVisit;
                long userLifetimeDays = userLifetimeMillis / (1000 * 60 * 60 * 24) + 1;
                historicalMetrics.put("user_lifetime_days", userLifetimeDays);

                if (visitDays != null && userLifetimeDays > 0) {
                    double activityRate = (double) visitDays / userLifetimeDays * 100;
                    activityRate = Math.min(activityRate, 100.0);
                    historicalMetrics.put("activity_rate_percent", String.format("%.1f", activityRate));
                } else {
                    historicalMetrics.put("activity_rate_percent", "0.0");
                }
            } else {
                historicalMetrics.put("user_lifetime_days", 0);
                historicalMetrics.put("activity_rate_percent", "0.0");
            }

            // 全时段行为分析
            JSONObject allTimeAnalysis = new JSONObject();
            allTimeAnalysis.put("all_time_most_visited_page", calculateMostFrequentFromMapState(allTimePageCountsState));
            allTimeAnalysis.put("all_time_most_frequent_province", calculateMostFrequentFromMapState(allTimeProvinceCountsState));
            allTimeAnalysis.put("total_unique_pages_visited", getKeyCount(allTimePageCountsState));
            allTimeAnalysis.put("total_provinces_visited", getKeyCount(allTimeProvinceCountsState));

            historicalMetrics.put("all_time_behavior", allTimeAnalysis);

            result.put("daily_metrics", dailyMetrics);
            result.put("historical_metrics", historicalMetrics);

            return result;
        }

        // 辅助方法保持不变
        private String calculateMostFrequent(Map<String, Integer> map) {
            return map.entrySet().stream()
                    .max(Map.Entry.comparingByValue())
                    .map(Map.Entry::getKey)
                    .orElse("unknown");
        }

        private String calculateMostFrequentFromMapState(MapState<String, Integer> mapState) throws Exception {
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

        private String getEnhancedPageType(String opa, String logType) {
            if (opa == null) return "unknown";
            if ("pageinfo".equals(opa)) {
                return logType != null ? logType : "unknown_page";
            }
            if (opa.contains("search")) return "search_action";
            if (opa.contains("click")) return "click_action";
            if (opa.contains("view")) return "view_action";
            if (opa.contains("order")) return "order_action";
            if (opa.contains("payment")) return "payment_action";
            return opa.startsWith("action_") ? opa.substring(7) : opa;
        }

        // 每日指标类
        private static class DailyMetrics {
            String date;
            int dailyVisits = 0;
            long firstVisitTime = 0;
            long lastVisitTime = 0;
            Map<String, Integer> pageCounts = new HashMap<>();
            Map<String, Integer> provinceCounts = new HashMap<>();
        }
    }
}