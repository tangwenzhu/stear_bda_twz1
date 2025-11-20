package com.sensitivewords;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import utils.ConfigUtils;
import utils.KafkaUtils;

import java.util.*;
import java.util.regex.Pattern;

public class SensitiveCommentDetection {
    private static final Logger logger = LoggerFactory.getLogger(SensitiveCommentDetection.class);

    // 敏感词分类（固定）
    private static final Map<String, List<String>> SENSITIVE_WORDS = new HashMap<>();
    static {
        SENSITIVE_WORDS.put("P0", Arrays.asList("敏感词1", "敏感词2", "政治敏感词"));
        SENSITIVE_WORDS.put("P1", Arrays.asList("脏话1", "脏话2", "地域歧视词"));
        SENSITIVE_WORDS.put("P2", Arrays.asList("一般敏感词1", "一般敏感词2"));
    }

    private String kafkaBroker;
    private String kafkaSourceTopic;
    private String dorisFenodes;
    private String dorisTable;
    private String dorisUser;
    private String dorisPassword;

    public static void main(String[] args) throws Exception {
        logger.info("=== 启动敏感评论检测作业（修复LABEL重复问题）===");

        SensitiveCommentDetection job = new SensitiveCommentDetection();
        job.initConfig();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // 配置检查点
        env.enableCheckpointing(30000); // 30秒检查点
        env.getCheckpointConfig().setCheckpointTimeout(120000);
        env.getCheckpointConfig().setTolerableCheckpointFailureNumber(5);
        env.setParallelism(1);

        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);

        // 1. 检查Kafka连接
        job.checkKafkaConnection();

        // 2. 注册Kafka源表
        job.createSourceTable(tableEnv);

        // 3. 测试读取Kafka数据
        DataStream<Row> testStream = job.testKafkaSource(tableEnv);

        // 4. 处理敏感词检测
        DataStream<CommentResult> resultStream = job.processSensitiveDetection(tableEnv, testStream);

        // 5. 注册Doris Sink（修复LABEL问题）
        job.createSinkTable(tableEnv);

        // 6. 写入Doris
        job.writeToDorisSafely(tableEnv, resultStream);

        logger.info("=== 作业启动完成 ===");
        env.execute("SensitiveCommentDetection-LabelFix");
    }

    /**
     * 检查Kafka连接
     */
    private void checkKafkaConnection() {
        try {
            logger.info("=== 检查Kafka连接 ===");
            logger.info("Kafka地址: {}", kafkaBroker);
            logger.info("Kafka主题: {}", kafkaSourceTopic);

            boolean topicExists = KafkaUtils.kafkaTopicExists(kafkaBroker, kafkaSourceTopic);
            logger.info("Kafka主题存在: {}", topicExists);

        } catch (Exception e) {
            logger.error("Kafka连接检查失败", e);
        }
    }

    /**
     * 测试读取Kafka源数据
     */
    private DataStream<Row> testKafkaSource(StreamTableEnvironment tableEnv) {
        logger.info("=== 测试读取Kafka数据 ===");

        // 转换为DataStream用于后续处理
        DataStream<Row> rowStream = tableEnv.toDataStream(
                tableEnv.sqlQuery("SELECT * FROM comment_source"),
                DataTypes.ROW(
                        DataTypes.FIELD("comment_id", DataTypes.STRING()),
                        DataTypes.FIELD("order_id", DataTypes.STRING()),
                        DataTypes.FIELD("user_id", DataTypes.STRING()),
                        DataTypes.FIELD("user_comment", DataTypes.STRING()),
                        DataTypes.FIELD("product_id", DataTypes.STRING()),
                        DataTypes.FIELD("product_name", DataTypes.STRING()),
                        DataTypes.FIELD("comment_type", DataTypes.STRING()),
                        DataTypes.FIELD("ds", DataTypes.STRING()),
                        DataTypes.FIELD("ts", DataTypes.BIGINT()),
                        DataTypes.FIELD("has_sensitive_word", DataTypes.BOOLEAN()),
                        DataTypes.FIELD("sale_amount", DataTypes.DOUBLE()),
                        DataTypes.FIELD("sale_num", DataTypes.INT()),
                        DataTypes.FIELD("_source_table", DataTypes.STRING())
                )
        );

        return rowStream
                .map(new DebugKafkaSourceMapFunction())
                .name("debug_kafka_source")
                .uid("debug_kafka_source");
    }

    /**
     * 处理敏感词检测
     */
    private DataStream<CommentResult> processSensitiveDetection(StreamTableEnvironment tableEnv, DataStream<Row> rowStream) {
        logger.info("=== 开始敏感词检测处理 ===");

        // Row转JSONObject
        SingleOutputStreamOperator<JSONObject> jsonStream = rowStream
                .map(new RowToJsonMapFunction())
                .name("row_to_json")
                .uid("row_to_json");

        // 过滤无效数据
        SingleOutputStreamOperator<JSONObject> validJsonStream = jsonStream
                .filter(new CommentFilterFunction())
                .name("filter_invalid_comment")
                .uid("filter_invalid_comment");

        // 敏感词检测
        SingleOutputStreamOperator<CommentResult> resultStream = validJsonStream
                .map(new SensitiveCommentDetector())
                .name("sensitive_comment_detector")
                .uid("sensitive_comment_detector");

        // 数据清理
        return resultStream
                .map(new DataCleanerMapFunction())
                .name("data_cleaner")
                .uid("data_cleaner");
    }

    /**
     * 清理字符串，移除特殊字符并限制长度
     */
    private static String cleanString(String input, int maxLength) {
        if (input == null) {
            return "";
        }

        // 移除控制字符和特殊字符
        String cleaned = input.replaceAll("[\\p{Cntrl}\\\\'\"]", " ").trim();

        // 限制长度
        if (cleaned.length() > maxLength) {
            cleaned = cleaned.substring(0, maxLength);
        }

        return cleaned;
    }

    /**
     * 初始化配置
     */
    private void initConfig() {
        try {
            this.kafkaBroker = ConfigUtils.getString("kafka.bootstrap.servers");
            this.kafkaSourceTopic = "realtime_v3_comments";
            this.dorisFenodes = ConfigUtils.getString("doris.fenodes");
            this.dorisTable = "db.comments";
            this.dorisUser = ConfigUtils.getString("doris.username");
            this.dorisPassword = ConfigUtils.getString("doris.password");

            // 使用硬编码值确保配置正确
            if (dorisFenodes == null || dorisFenodes.contains("${")) {
                this.dorisFenodes = "172.23.14.62:8030";
                this.dorisUser = "root";
                this.dorisPassword = "";
            }

            if (kafkaBroker == null || kafkaBroker.contains("${")) {
                this.kafkaBroker = "172.23.14.62:9092";
            }

            validateConfig();
            logger.info("配置初始化完成");

        } catch (Exception e) {
            logger.error("配置初始化失败", e);
            throw new RuntimeException("配置加载异常", e);
        }
    }

    private void validateConfig() {
        if (kafkaBroker == null || kafkaBroker.isEmpty()) {
            throw new RuntimeException("Kafka broker配置为空");
        }
        if (dorisFenodes == null || dorisFenodes.isEmpty()) {
            throw new RuntimeException("Doris FE配置为空");
        }
    }

    /**
     * 创建Kafka源表
     */
    private void createSourceTable(StreamTableEnvironment tableEnv) {
        String sourceDDL = String.format("CREATE TABLE comment_source (\n" +
                "  comment_id STRING,\n" +
                "  order_id STRING,\n" +
                "  user_id STRING,\n" +
                "  user_comment STRING,\n" +
                "  product_id STRING,\n" +
                "  product_name STRING,\n" +
                "  comment_type STRING,\n" +
                "  ds STRING,\n" +
                "  ts BIGINT,\n" +
                "  has_sensitive_word BOOLEAN,\n" +
                "  sale_amount DOUBLE,\n" +
                "  sale_num INT,\n" +
                "  _source_table STRING\n" +
                ") WITH (\n" +
                "  'connector' = 'kafka',\n" +
                "  'topic' = '%s',\n" +
                "  'properties.bootstrap.servers' = '%s',\n" +
                "  'properties.group.id' = 'sensitive_comment_label_fix',\n" +
                "  'scan.startup.mode' = 'earliest-offset',\n" +
                "  'format' = 'json',\n" +
                "  'json.ignore-parse-errors' = 'true'\n" +
                ")", kafkaSourceTopic, kafkaBroker);

        try {
            tableEnv.executeSql("DROP TABLE IF EXISTS comment_source");
            tableEnv.executeSql(sourceDDL);
            logger.info("Kafka源表创建成功");
        } catch (Exception e) {
            logger.error("Kafka源表创建失败", e);
            throw e;
        }
    }

    /**
     * 创建Doris Sink表（修复LABEL重复问题）
     */
    private void createSinkTable(StreamTableEnvironment tableEnv) {
        // 生成唯一的label前缀
        String labelPrefix = "flink_sensitive_" + System.currentTimeMillis() % 10000;

        String sinkDDL = String.format("CREATE TABLE comment_sink (\n" +
                "  user_id STRING,\n" +
                "  order_id STRING,\n" +
                "  user_name STRING,\n" +
                "  `comment` STRING,\n" +
                "  is_black INT,\n" +
                "  comment_level STRING,\n" +
                "  sensitive_words STRING,\n" +
                "  ds STRING,\n" +
                "  ts BIGINT\n" +
                ") WITH (\n" +
                "  'connector' = 'doris',\n" +
                "  'fenodes' = '%s',\n" +
                "  'table.identifier' = '%s',\n" +
                "  'username' = '%s',\n" +
                "  'password' = '%s',\n" +
                "  'sink.buffer-flush.max-rows' = '1000',\n" +
                "  'sink.buffer-flush.interval' = '10000ms',\n" +
                "  'sink.max-retries' = '3',\n" +
                "  'sink.properties.format' = 'json',\n" +
                "  'sink.properties.read_json_by_line' = 'true',\n" +
                "  'sink.properties.strip_outer_array' = 'true',\n" +
                "  'sink.label-prefix' = '%s',\n" +  // 关键：设置唯一的label前缀
                "  'sink.enable-2pc' = 'false',\n" +   // 禁用两阶段提交，避免事务冲突
                "  'sink.properties.columns' = 'user_id,order_id,user_name,comment,is_black,comment_level,sensitive_words,ds,ts'\n" +
                ")", dorisFenodes, dorisTable, dorisUser, dorisPassword, labelPrefix);

        try {
            tableEnv.executeSql("DROP TABLE IF EXISTS comment_sink");
            tableEnv.executeSql(sinkDDL);
            logger.info("Doris Sink表创建成功，label前缀: {}", labelPrefix);
        } catch (Exception e) {
            logger.error("Doris Sink表创建失败", e);
            throw e;
        }
    }

    /**
     * 安全写入Doris
     */
    private void writeToDorisSafely(StreamTableEnvironment tableEnv, DataStream<CommentResult> resultStream) {
        // 添加监控
        DataStream<CommentResult> monitoredStream = resultStream
                .map(new MonitorDorisOutputMapFunction())
                .name("monitor_doris_output")
                .uid("monitor_doris_output");

        tableEnv.createTemporaryView("comment_result", monitoredStream,
                org.apache.flink.table.api.Schema.newBuilder()
                        .column("userId", DataTypes.STRING())
                        .column("orderId", DataTypes.STRING())
                        .column("userName", DataTypes.STRING())
                        .column("comment", DataTypes.STRING())
                        .column("isBlack", DataTypes.INT())
                        .column("commentLevel", DataTypes.STRING())
                        .column("sensitiveWords", DataTypes.STRING())
                        .column("ds", DataTypes.STRING())
                        .column("ts", DataTypes.BIGINT())
                        .build());

        // 使用INSERT语句
        String insertSql = "INSERT INTO comment_sink " +
                "SELECT userId, orderId, userName, `comment`, isBlack, commentLevel, sensitiveWords, ds, ts " +
                "FROM comment_result";

        try {
            tableEnv.executeSql(insertSql);
            logger.info("Doris写入SQL执行成功");
        } catch (Exception e) {
            logger.error("Doris写入失败", e);
            throw e;
        }
    }

    // ==================== 静态内部类 ====================

    /**
     * 调试Kafka源数据MapFunction
     */
    private static class DebugKafkaSourceMapFunction implements MapFunction<Row, Row> {
        private int recordCount = 0;

        @Override
        public Row map(Row row) throws Exception {
            recordCount++;
            String commentId = row.getField(0) != null ? row.getField(0).toString() : "null";
            String userId = row.getField(2) != null ? row.getField(2).toString() : "null";

            if (recordCount % 50 == 1) {
                logger.info("📥 收到Kafka数据 [{}]: comment_id={}, user_id={}",
                        recordCount, commentId, userId);
            }

            return row;
        }
    }

    /**
     * Row转JSONObject
     */
    private static class RowToJsonMapFunction implements MapFunction<Row, JSONObject> {
        @Override
        public JSONObject map(Row row) {
            try {
                JSONObject json = new JSONObject();
                json.put("comment_id", row.getField(0));
                json.put("order_id", row.getField(1));
                json.put("user_id", row.getField(2));
                json.put("user_comment", row.getField(3));
                json.put("product_id", row.getField(4));
                json.put("product_name", row.getField(5));
                json.put("comment_type", row.getField(6));
                json.put("ds", row.getField(7));
                json.put("ts", row.getField(8));
                json.put("has_sensitive_word", row.getField(9));
                json.put("sale_amount", row.getField(10));
                json.put("sale_num", row.getField(11));
                json.put("_source_table", row.getField(12));
                return json;
            } catch (Exception e) {
                logger.error("Row转JSON失败", e);
                return new JSONObject();
            }
        }
    }

    /**
     * 评论数据过滤
     */
    private static class CommentFilterFunction implements FilterFunction<JSONObject> {
        @Override
        public boolean filter(JSONObject json) {
            try {
                String comment = json.getString("user_comment");
                boolean isValid = comment != null && !comment.trim().isEmpty();
                if (!isValid) {
                    logger.debug("过滤掉空评论: {}", json.getString("comment_id"));
                }
                return isValid;
            } catch (Exception e) {
                logger.error("过滤异常", e);
                return false;
            }
        }
    }

    /**
     * 数据清理MapFunction
     */
    private static class DataCleanerMapFunction implements MapFunction<CommentResult, CommentResult> {
        @Override
        public CommentResult map(CommentResult result) throws Exception {
            // 清理数据，确保符合Doris要求
            result.setUserId(cleanString(result.getUserId(), 100));
            result.setOrderId(cleanString(result.getOrderId(), 100));
            result.setUserName(cleanString(result.getUserName(), 100));
            result.setComment(cleanString(result.getComment(), 1000));
            result.setCommentLevel(cleanString(result.getCommentLevel(), 10));

            // 确保敏感词JSON格式正确
            String sensitiveWords = result.getSensitiveWords();
            if (sensitiveWords != null && !sensitiveWords.isEmpty()) {
                try {
                    JSON.parseObject(sensitiveWords);
                } catch (Exception e) {
                    result.setSensitiveWords("{}");
                }
            } else {
                result.setSensitiveWords("{}");
            }

            result.setDs(cleanString(result.getDs(), 10));

            // 确保时间戳有效
            if (result.getTs() == null || result.getTs() <= 0) {
                result.setTs(System.currentTimeMillis());
            }

            return result;
        }
    }

    /**
     * 监控Doris输出MapFunction
     */
    private static class MonitorDorisOutputMapFunction implements MapFunction<CommentResult, CommentResult> {
        private int count = 0;

        @Override
        public CommentResult map(CommentResult result) throws Exception {
            count++;
            // 每10条记录打印一次，监控数据流
            if (count % 10 == 1) {
                logger.info("📤 准备写入Doris [{}]: user_id={}, comment_level={}, comment={}...",
                        count, result.getUserId(), result.getCommentLevel(),
                        result.getComment().length() > 30 ?
                                result.getComment().substring(0, 30) + "..." : result.getComment());
            }
            return result;
        }
    }

    /**
     * 敏感词检测核心逻辑
     */
    public static class SensitiveCommentDetector extends RichMapFunction<JSONObject, CommentResult> {
        private transient Map<String, List<Pattern>> sensitivePatterns;

        @Override
        public void open(Configuration parameters) {
            sensitivePatterns = new HashMap<>();
            for (Map.Entry<String, List<String>> entry : SENSITIVE_WORDS.entrySet()) {
                String level = entry.getKey();
                List<Pattern> patterns = new ArrayList<>();
                for (String word : entry.getValue()) {
                    if (word != null && !word.trim().isEmpty()) {
                        Pattern pattern = Pattern.compile("\\b" + Pattern.quote(word.trim()) + "\\b", Pattern.CASE_INSENSITIVE);
                        patterns.add(pattern);
                    }
                }
                sensitivePatterns.put(level, patterns);
            }
            logger.info("敏感词模式初始化完成");
        }

        @Override
        public CommentResult map(JSONObject json) {
            CommentResult result = new CommentResult();
            try {
                String userId = json.getString("user_id");
                String orderId = json.getString("order_id");
                String comment = json.getString("user_comment");
                String ds = json.getString("ds");
                Long ts = json.getLong("ts");

                result.setUserId(userId != null ? userId : "unknown");
                result.setOrderId(orderId != null ? orderId : "unknown");
                result.setComment(comment != null ? comment : "");
                result.setDs(ds != null ? ds : "1970-01-01");
                result.setTs(ts != null ? ts : System.currentTimeMillis());
                result.setUserName("");
                result.setIsBlack(0);
                result.setCommentLevel("P3");
                result.setSensitiveWords("{}");

                Map<String, List<String>> detected = detectSensitiveWords(comment);
                if (!detected.isEmpty()) {
                    result.setIsBlack(1);
                    result.setCommentLevel(getMaxLevel(detected));
                    result.setSensitiveWords(JSON.toJSONString(detected));
                    logger.info("🚨 检测到敏感词: user={}, level={}, words={}",
                            userId, result.getCommentLevel(), detected.keySet());
                }

            } catch (Exception e) {
                logger.error("检测异常", e);
            }
            return result;
        }

        private Map<String, List<String>> detectSensitiveWords(String comment) {
            Map<String, List<String>> detected = new HashMap<>();
            if (comment == null) return detected;

            for (Map.Entry<String, List<Pattern>> entry : sensitivePatterns.entrySet()) {
                String level = entry.getKey();
                List<String> words = new ArrayList<>();
                for (Pattern p : entry.getValue()) {
                    if (p.matcher(comment).find()) {
                        String originalWord = p.pattern()
                                .replace("\\b", "")
                                .replace("\\Q", "")
                                .replace("\\E", "")
                                .replace("(?i)", "");
                        words.add(originalWord);
                    }
                }
                if (!words.isEmpty()) {
                    detected.put(level, words);
                }
            }
            return detected;
        }

        private String getMaxLevel(Map<String, List<String>> detected) {
            if (detected.containsKey("P0")) return "P0";
            if (detected.containsKey("P1")) return "P1";
            if (detected.containsKey("P2")) return "P2";
            return "P3";
        }
    }

    /**
     * 检测结果POJO
     */
    public static class CommentResult {
        private String userId;
        private String orderId;
        private String userName;
        private String comment;
        private int isBlack;
        private String commentLevel;
        private String sensitiveWords;
        private String ds;
        private Long ts;

        // Getters and Setters
        public String getUserId() { return userId; }
        public void setUserId(String userId) { this.userId = userId; }
        public String getOrderId() { return orderId; }
        public void setOrderId(String orderId) { this.orderId = orderId; }
        public String getUserName() { return userName; }
        public void setUserName(String userName) { this.userName = userName; }
        public String getComment() { return comment; }
        public void setComment(String comment) { this.comment = comment; }
        public int getIsBlack() { return isBlack; }
        public void setIsBlack(int isBlack) { this.isBlack = isBlack; }
        public String getCommentLevel() { return commentLevel; }
        public void setCommentLevel(String commentLevel) { this.commentLevel = commentLevel; }
        public String getSensitiveWords() { return sensitiveWords; }
        public void setSensitiveWords(String sensitiveWords) { this.sensitiveWords = sensitiveWords; }
        public String getDs() { return ds; }
        public void setDs(String ds) { this.ds = ds; }
        public Long getTs() { return ts; }
        public void setTs(Long ts) { this.ts = ts; }
    }
}