package com.zbiao;


import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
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
import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import utils.KafkaUtils;

import java.sql.Connection;
import java.sql.DriverManager;
import java.text.SimpleDateFormat;
import java.util.*;
import java.util.stream.Collectors;



//2. 历史天 + 当天 共计搜索词TOP10(每天的词云)



public class DbusLogETLMetricLogWorldTop10 {

    private static final String KAFKA_BOTSTRAP_SERVERS = "172.23.14.62:9092";
    private static final String KAFKA_LOG_TOPIC = "realtime_v3_logs";

    // Doris 配置
    private static final String DORIS_FE_NODES = "172.23.14.62:9030";
    private static final String DORIS_DATABASE = "log_analysis";
    private static final String DORIS_USERNAME = "root";
    private static final String DORIS_PASSWORD = "";
    private static final String DORIS_TABLE = "user_profile_analysis";

    public static void main(String[] args) throws Exception {
        System.setProperty("HADOOP_USER_NAME", "root");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.getCheckpointConfig().setCheckpointInterval(Long.MAX_VALUE);
        env.setRestartStrategy(RestartStrategies.noRestart());
        env.setParallelism(1);

        // 1. 测试 Doris 连接
        if (!testDorisConnection()) {
            System.err.println("❌ Doris 连接测试失败");
            return;
        }

        // 2️⃣ 读取Kafka源
        DataStreamSource<String> originKafkaLogDs = env.fromSource(
                KafkaUtils.buildKafkaSecureSource(KAFKA_BOTSTRAP_SERVERS, KAFKA_LOG_TOPIC,
                        new java.util.Date().toString(), OffsetsInitializer.earliest()),
                WatermarkStrategy.forMonotonousTimestamps(),
                "_log_kafka_source_realtime_v3_logs"
        );

        // 3️⃣ 展开keywords数组，提取每个搜索词 + 日期
        SingleOutputStreamOperator<Tuple2<String, String>> wordAndDateDs = originKafkaLogDs
                .flatMap(new FlatMapFunction<String, Tuple2<String, String>>() {
                    @Override
                    public void flatMap(String json, Collector<Tuple2<String, String>> out) throws Exception {
                        try {
                            JSONObject obj = JSON.parseObject(json);

                            // 只处理搜索日志
                            String logType = obj.getString("log_type");
                            if (!"search".equals(logType)) {
                                return;
                            }

                            // 获取keywords数组
                            JSONArray keywords = obj.getJSONArray("keywords");
                            if (keywords == null || keywords.isEmpty()) {
                                return;
                            }

                            // 处理时间戳
                            long ts = obj.getLongValue("ts");
                            int len = String.valueOf(ts).length();
                            if (len == 10) ts *= 1000L;
                            else if (len == 16) ts /= 1000L;

                            String date = new SimpleDateFormat("yyyy-MM-dd").format(new java.util.Date(ts));

                            // 展开keywords数组中的每个词
                            for (int i = 0; i < keywords.size(); i++) {
                                String keyword = keywords.getString(i);
                                if (keyword != null && !keyword.trim().isEmpty()) {
                                    out.collect(Tuple2.of(keyword.trim(), date));
                                    System.out.println("📥 Received: " + keyword.trim() + " for date: " + date);
                                }
                            }

                        } catch (Exception e) {
                            System.err.println("Parse error: " + e.getMessage());
                        }
                    }
                })
                .returns(Types.TUPLE(Types.STRING, Types.STRING));

        // 4️⃣ 🔥 修复：按日期分组，让同一天的所有数据进入同一个处理器
        KeyedStream<Tuple2<String, String>, String> keyed = wordAndDateDs.keyBy(t -> t.f1);

        // 5️⃣ 修复版：确保每个日期输出完整的Top10
        SingleOutputStreamOperator<String> rankedStream = keyed.process(new KeyedProcessFunction<String, Tuple2<String, String>, String>() {
            private transient MapState<String, Long> wordCountState; // 词语 -> 计数
            private transient ValueState<Boolean> timerRegisteredState;
            private static final long TIMER_INTERVAL = 30000L; // 30秒触发一次

            @Override
            public void open(Configuration parameters) {
                // 词频状态
                MapStateDescriptor<String, Long> wordCountDesc =
                        new MapStateDescriptor<>("word_counts", Types.STRING, Types.LONG);
                wordCountState = getRuntimeContext().getMapState(wordCountDesc);

                // 定时器注册状态
                ValueStateDescriptor<Boolean> timerDesc =
                        new ValueStateDescriptor<>("timer_registered", Types.BOOLEAN);
                timerRegisteredState = getRuntimeContext().getState(timerDesc);
            }

            @Override
            public void processElement(Tuple2<String, String> value, Context ctx, Collector<String> out) throws Exception {
                String word = value.f0;
                String date = ctx.getCurrentKey();

                // 更新词频统计
                Long count = wordCountState.get(word);
                if (count == null) count = 0L;
                wordCountState.put(word, count + 1);

                System.out.println("📊 " + date + " - " + word + " = " + (count + 1));

                // 注册定时器（只注册一次）
                if (timerRegisteredState.value() == null) {
                    long nextTimerTimestamp = ctx.timerService().currentProcessingTime() + TIMER_INTERVAL;
                    ctx.timerService().registerProcessingTimeTimer(nextTimerTimestamp);
                    timerRegisteredState.update(true);
                    System.out.println("⏰ Timer registered for date: " + date + " at: " + new Date(nextTimerTimestamp));
                }
            }

            @Override
            public void onTimer(long timestamp, OnTimerContext ctx, Collector<String> out) throws Exception {
                String date = ctx.getCurrentKey();
                System.out.println("⏰ Timer triggered for date: " + date + " at: " + new Date(timestamp));

                // 收集该日期所有词语和计数
                List<Map.Entry<String, Long>> allWords = new ArrayList<>();
                for (Map.Entry<String, Long> entry : wordCountState.entries()) {
                    allWords.add(entry);
                }

                System.out.println("📈 Total words for " + date + ": " + allWords.size());

                if (allWords.isEmpty()) {
                    System.out.println("❌ No data for date: " + date);
                    return;
                }

                // 排序并取Top10
                List<Map.Entry<String, Long>> top10 = allWords.stream()
                        .sorted((a, b) -> Long.compare(b.getValue(), a.getValue()))
                        .limit(10)
                        .collect(Collectors.toList());

                // 生成完整的Top10排名数据
                String updateTime = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new java.util.Date());

                for (int rank = 1; rank <= top10.size(); rank++) {
                    Map.Entry<String, Long> entry = top10.get(rank - 1);

                    JSONObject result = new JSONObject();
                    result.put("log_date", date);
                    result.put("word_rank", rank);  // 从1到10的完整排名
                    result.put("search_word", entry.getKey());
                    result.put("search_count", entry.getValue());
                    result.put("update_time", updateTime);

                    String resultJson = result.toString();
                    System.out.println("🏆 " + date + " Rank " + rank + ": " + entry.getKey() + " = " + entry.getValue());
                    out.collect(resultJson);
                }

                System.out.println("✅ Generated " + top10.size() + " ranked records for date: " + date);

                // 注册下一个定时器
                long nextTimerTimestamp = timestamp + TIMER_INTERVAL;
                ctx.timerService().registerProcessingTimeTimer(nextTimerTimestamp);
                System.out.println("⏰ Next timer registered for: " + new Date(nextTimerTimestamp));
            }
        });

        // 6️⃣ 输出到控制台
        rankedStream.print().name("Ranked Search Words");

        // 7️⃣ 写入Doris
        rankedStream.addSink(
                JdbcSink.sink(
                        "INSERT INTO " + DORIS_TABLE + " (log_date, word_rank, search_word, search_count, update_time) " +
                                "VALUES (?, ?, ?, ?, ?)",
                        (statement, jsonStr) -> {
                            try {
                                JSONObject obj = JSON.parseObject(jsonStr);

                                String logDate = obj.getString("log_date");
                                int wordRank = obj.getIntValue("word_rank");
                                String searchWord = obj.getString("search_word");
                                long searchCount = obj.getLongValue("search_count");
                                String updateTime = obj.getString("update_time");

                                statement.setDate(1, java.sql.Date.valueOf(logDate));
                                statement.setInt(2, wordRank);
                                statement.setString(3, searchWord);
                                statement.setLong(4, searchCount);
                                statement.setString(5, updateTime);

                                System.out.println("💾 Doris: " + logDate + " Rank " + wordRank + " - " + searchWord + " (" + searchCount + ")");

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
        ).name("Doris Ranked Sink").setParallelism(1);

        System.out.println("🚀 Starting Flink job with ranked output...");
        env.execute("Search Word TOP10 Ranked Version");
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
}