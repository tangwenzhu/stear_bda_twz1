package com.cs;// SensitiveCommentProcessor.java

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public class SensitiveCommentDetectionFixed {

    private static final Logger logger = LoggerFactory.getLogger(SensitiveCommentDetectionFixed.class);

    // 敏感词模式（简化版，实际应该从文件加载）
    private static final Map<String, List<Pattern>> SENSITIVE_PATTERNS = new HashMap<>();

    static {
        // P0级别敏感词
        SENSITIVE_PATTERNS.put("P0", Arrays.asList(
                Pattern.compile("习近平"), Pattern.compile("共产党"), Pattern.compile("政府"),
                Pattern.compile("色情"), Pattern.compile("淫秽"), Pattern.compile("毒品")
        ));

        // P1级别敏感词
        SENSITIVE_PATTERNS.put("P1", Arrays.asList(
                Pattern.compile("傻逼"), Pattern.compile("脑残"), Pattern.compile("废物"),
                Pattern.compile("河南人"), Pattern.compile("东北人"), Pattern.compile("外地人")
        ));

        // P2级别敏感词
        SENSITIVE_PATTERNS.put("P2", Arrays.asList(
                Pattern.compile("不好"), Pattern.compile("差劲"), Pattern.compile("垃圾"),
                Pattern.compile("骗人"), Pattern.compile("上当")
        ));
    }

    public static DataStream<JSONObject> processCommentStream(DataStream<JSONObject> inputStream) {
        return inputStream
                // 过滤出评论数据
                .filter((FilterFunction<JSONObject>) data -> {
                    if (data == null || data.isEmpty()) return false;

                    JSONObject source = data.getJSONObject("source");
                    if (source == null) return false;

                    String table = source.getString("table");
                    return "oms_order_user_comment".equals(table);
                })
                .name("filterCommentData")
                .uid("filterCommentData")

                // 敏感词检测
                .map((MapFunction<JSONObject, JSONObject>) data -> {
                    try {
                        JSONObject after = data.getJSONObject("after");
                        if (after == null) return data;

                        String comment = after.getString("user_comment");
                        if (comment == null) return data;

                        // 检测敏感词
                        Map<String, List<String>> detectedWords = detectSensitiveWords(comment);

                        // 确定最高敏感等级
                        String sensitiveLevel = "P2";
                        if (!detectedWords.get("P0").isEmpty()) {
                            sensitiveLevel = "P0";
                        } else if (!detectedWords.get("P1").isEmpty()) {
                            sensitiveLevel = "P1";
                        }

                        // 合并所有敏感词列表
                        List<String> allSensitiveWords = new ArrayList<>();
                        allSensitiveWords.addAll(detectedWords.get("P0"));
                        allSensitiveWords.addAll(detectedWords.get("P1"));
                        allSensitiveWords.addAll(detectedWords.get("P2"));

                        // 更新数据
                        after.put("detected_sensitive_level", sensitiveLevel);
                        after.put("detected_sensitive_words", String.join(",", allSensitiveWords));
                        after.put("is_black_comment", !detectedWords.get("P0").isEmpty() ||
                                !detectedWords.get("P1").isEmpty());

                        logger.info("敏感词检测结果 - 等级: {}, 用户: {}, 订单: {}",
                                sensitiveLevel, after.getString("user_id"), after.getString("order_id"));

                        return data;

                    } catch (Exception e) {
                        logger.error("敏感词检测失败: {}", e.getMessage());
                        return data;
                    }
                })
                .name("detectSensitiveWords")
                .uid("detectSensitiveWords");
    }

    private static Map<String, List<String>> detectSensitiveWords(String text) {
        Map<String, List<String>> result = new HashMap<>();
        result.put("P0", new ArrayList<>());
        result.put("P1", new ArrayList<>());
        result.put("P2", new ArrayList<>());

        if (text == null || text.isEmpty()) {
            return result;
        }

        // 简化的敏感词检测（实际应该使用更复杂的算法）
        for (Map.Entry<String, List<Pattern>> entry : SENSITIVE_PATTERNS.entrySet()) {
            String level = entry.getKey();
            for (Pattern pattern : entry.getValue()) {
                if (pattern.matcher(text).find()) {
                    result.get(level).add(pattern.pattern());
                }
            }
        }

        return result;
    }

    // 主方法示例（如果需要独立运行）
    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Kafka配置
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", "172.23.14.62:9092");
        properties.setProperty("group.id", "sensitive-comment-detector");

        // 从Kafka读取数据
        DataStream<String> kafkaStream = env
                .addSource(new FlinkKafkaConsumer<>("realtime_v3_comments",
                        new SimpleStringSchema(), properties));

        // 转换为JSONObject
        DataStream<JSONObject> inputStream = kafkaStream.map(new MapFunction<String, JSONObject>() {
            @Override
            public JSONObject map(String value) throws Exception {
                return JSON.parseObject(value);
            }
        });

        DataStream<JSONObject> processedStream = processCommentStream(inputStream);
        processedStream.print();

        env.execute("Sensitive Comment Detection");
    }
}