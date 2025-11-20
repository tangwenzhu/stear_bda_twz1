package com.zbiao;

import org.apache.doris.flink.sink.writer.serializer.SimpleStringSerializer;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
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

// Doris 相关导入
import org.apache.doris.flink.cfg.DorisExecutionOptions;
import org.apache.doris.flink.cfg.DorisOptions;
import org.apache.doris.flink.cfg.DorisReadOptions;
import org.apache.doris.flink.sink.DorisSink;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import utils.KafkaUtils;
import utils.WaterMarkUtils;

import java.text.SimpleDateFormat;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.Properties;

//画像 每个用户 登陆的天数(分别是多少号)，在登陆期间
//是否有购买行为，是否有搜索行为，是否有浏览行为，
//登陆时间是什么时间段 -> json -> es


public class DbusLogETLMetricJsonEs {

    private static final String KAFKA_BOTSTRAP_SERVERS = "172.23.14.62:9092";
    private static final String KAFKA_LOG_TOPIC = "realtime_v3_logs";

    // Doris 配置
    private static final String DORIS_FE_NODES = "172.23.14.62:8030";
    private static final String DORIS_DATABASE = "log_analysis";
    private static final String DORIS_TABLE = "user_profile_analysis";
    private static final String DORIS_USERNAME = "root";
    private static final String DORIS_PASSWORD = "";

    public static void main(String[] args) throws Exception {
        System.setProperty("HADOOP_USER_NAME","root");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        env.setParallelism(2);
        env.setStateBackend(new HashMapStateBackend());
        env.enableCheckpointing(60000);
        CheckpointConfig checkpointConfig = env.getCheckpointConfig();
        checkpointConfig.setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
        checkpointConfig.setCheckpointTimeout(660000);
        checkpointConfig.setMinPauseBetweenCheckpoints(2000);
        checkpointConfig.setTolerableCheckpointFailureNumber(3);
        checkpointConfig.enableExternalizedCheckpoints(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(3, Time.of(10, TimeUnit.SECONDS)));

        // 1️⃣ 读取 Kafka 数据
        DataStreamSource<String> originKafkaLogDs = env.fromSource(
                KafkaUtils.buildKafkaSecureSource(KAFKA_BOTSTRAP_SERVERS, KAFKA_LOG_TOPIC, new Date().toString(), OffsetsInitializer.earliest()),
                WaterMarkUtils.publicAssignWatermarkStrategy("ts", 5L),
                "_log_kafka_source_realtime_v3_logs"
        );

        // 2️⃣ 用户画像分析
        SingleOutputStreamOperator<String> userProfileStream = originKafkaLogDs
                .keyBy(json -> {
                    try {
                        JSONObject obj = JSON.parseObject(json);
                        String userId = obj.getString("user_id");
                        return userId != null ? userId : "unknown";
                    } catch (Exception e) {
                        return "unknown";
                    }
                })
                .process(new UserProfileAnalyzer());

        // 3️⃣ 输出结果到控制台
        userProfileStream.print().name("用户画像分析指标");

        // 4️⃣ 数据转换和清洗
        SingleOutputStreamOperator<String> cleanedStream = userProfileStream
                .map(value -> {
                    try {
                        System.out.println("🔍 原始用户画像数据: " + value);

                        JSONObject obj = JSON.parseObject(value);
                        String userId = obj.getString("user_id");
                        String analysisDate = obj.getString("analysis_date");

                        // 数据验证和清洗
                        if (userId == null || userId.isEmpty() || "unknown".equals(userId)) {
                            System.out.println("⚠️ 无效用户ID，跳过: " + value);
                            return null;
                        }

                        if (analysisDate == null || analysisDate.isEmpty()) {
                            analysisDate = new SimpleDateFormat("yyyy-MM-dd").format(new Date());
                            obj.put("analysis_date", analysisDate);
                        }

                        // 确保update_time字段存在
                        if (!obj.containsKey("update_time")) {
                            obj.put("update_time", new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date()));
                        }

                        // 构建适合Doris存储的格式
                        JSONObject dorisRecord = buildDorisRecord(obj);
                        String cleanedValue = dorisRecord.toJSONString();

                        System.out.println("✅ 清洗后Doris数据: " + cleanedValue);
                        return cleanedValue;

                    } catch (Exception e) {
                        System.err.println("❌ 数据清洗错误: " + e.getMessage());
                        return null;
                    }
                })
                .filter(Objects::nonNull)
                .name("data_cleaner");

        // 5️⃣ 创建Doris Sink并写入数据
        boolean dorisSinkCreated = false;
        try {
            System.out.println("🔄 创建Doris Sink...");
            DorisSink<String> dorisSink = createUserProfileDorisSink();

            if (dorisSink != null) {
                // 添加写入前的调试信息
                SingleOutputStreamOperator<String> finalStream = cleanedStream
                        .map(value -> {
                            System.out.println("🎯 准备写入Doris: " + value);
                            return value;
                        })
                        .name("pre_write_debug");

                // 写入Doris
                finalStream.sinkTo(dorisSink)
                        .name("doris_sink_user_profile")
                        .setParallelism(1);

                System.out.println("✅ Doris Sink创建成功");
                dorisSinkCreated = true;
            }

        } catch (Exception e) {
            System.err.println("❌ 创建Doris Sink失败: " + e.getMessage());
            e.printStackTrace();

            // 备用方案：输出到文件
            System.out.println("⚠️ 使用备用方案：输出到文件");
            cleanedStream
                    .writeAsText("/tmp/user_profile_output_" + System.currentTimeMillis() + ".json")
                    .name("file_sink_backup")
                    .setParallelism(1);
        }

        // 6️⃣ 执行任务
        System.out.println("🚀 开始执行Flink任务...");
        System.out.println("Doris Sink状态: " + (dorisSinkCreated ? "✅ 已启用" : "❌ 已禁用，使用文件输出"));

        // 检查Doris表结构
        checkDorisTableStructure();

        env.execute("用户画像行为分析（Doris存储）");
    }

    /**
     * 创建用户画像Doris Sink
     */
    private static DorisSink<String> createUserProfileDorisSink() {
        System.out.println("🔧 创建用户画像Doris Sink...");

        try {
            // Doris连接配置
            DorisOptions dorisOptions = DorisOptions.builder()
                    .setFenodes(DORIS_FE_NODES)
                    .setTableIdentifier(DORIS_DATABASE + "." + DORIS_TABLE)
                    .setUsername(DORIS_USERNAME)
                    .setPassword(DORIS_PASSWORD)
                    .build();

            // Stream Load配置
            Properties streamLoadProps = new Properties();
            streamLoadProps.setProperty("format", "json");
            streamLoadProps.setProperty("strip_outer_array", "true");
            streamLoadProps.setProperty("max_filter_ratio", "0.5");
            streamLoadProps.setProperty("strict_mode", "false");

            // 列映射 - 根据实际表结构调整
            streamLoadProps.setProperty("columns",
                    "user_id,analysis_date,login_behavior,behavior_features,time_preference,user_tags,comprehensive_score,update_time");

            DorisExecutionOptions executionOptions = DorisExecutionOptions.builder()
                    .setLabelPrefix("user_profile_" + System.currentTimeMillis())
                    .setStreamLoadProp(streamLoadProps)
                    .setBufferSize(64 * 1024)
                    .setBufferCount(100)
                    .setMaxRetries(3)
                    .setCheckInterval(5000)
                    .build();

            DorisReadOptions readOptions = DorisReadOptions.builder()
                    .setRequestConnectTimeoutMs(60000)
                    .setRequestReadTimeoutMs(60000)
                    .setRequestRetries(3)
                    .build();

            DorisSink<String> sink = DorisSink.<String>builder()
                    .setDorisReadOptions(readOptions)
                    .setDorisExecutionOptions(executionOptions)
                    .setDorisOptions(dorisOptions)
                    .setSerializer(new SimpleStringSerializer())
                    .build();

            System.out.println("✅ 用户画像Doris Sink构建成功");
            return sink;

        } catch (Exception e) {
            System.err.println("❌ 构建Doris Sink时发生错误: " + e.getMessage());
            e.printStackTrace();
            return null;
        }
    }

    /**
     * 构建适合Doris存储的记录格式
     */
    private static JSONObject buildDorisRecord(JSONObject original) {
        JSONObject dorisRecord = new JSONObject();

        // 基础字段
        dorisRecord.put("user_id", original.getString("user_id"));
        dorisRecord.put("analysis_date", original.getString("analysis_date"));
        dorisRecord.put("update_time", original.getString("update_time"));

        // 嵌套JSON字段 - Doris支持JSON类型
        if (original.containsKey("login_behavior")) {
            dorisRecord.put("login_behavior", original.getJSONObject("login_behavior").toJSONString());
        }

        if (original.containsKey("behavior_features")) {
            dorisRecord.put("behavior_features", original.getJSONObject("behavior_features").toJSONString());
        }

        if (original.containsKey("time_preference")) {
            dorisRecord.put("time_preference", original.getJSONObject("time_preference").toJSONString());
        }

        if (original.containsKey("user_tags")) {
            dorisRecord.put("user_tags", original.getJSONArray("user_tags").toJSONString());
        }

        if (original.containsKey("comprehensive_score")) {
            dorisRecord.put("comprehensive_score", original.getJSONObject("comprehensive_score").toJSONString());
        }

        return dorisRecord;
    }

    /**
     * 检查Doris表结构
     */
    private static void checkDorisTableStructure() {
        System.out.println("🔍 Doris表结构检查...");
        System.out.println("   数据库: " + DORIS_DATABASE);
        System.out.println("   表名: " + DORIS_TABLE);

        System.out.println("   建议的表结构SQL:");
        System.out.println("   CREATE TABLE IF NOT EXISTS " + DORIS_DATABASE + "." + DORIS_TABLE + " (");
        System.out.println("     user_id VARCHAR(50) NOT NULL COMMENT '用户ID',");
        System.out.println("     analysis_date DATE NOT NULL COMMENT '分析日期',");
        System.out.println("     login_behavior JSON COMMENT '登录行为分析',");
        System.out.println("     behavior_features JSON COMMENT '行为特征分析',");
        System.out.println("     time_preference JSON COMMENT '时间段偏好',");
        System.out.println("     user_tags JSON COMMENT '用户标签',");
        System.out.println("     comprehensive_score JSON COMMENT '综合评分',");
        System.out.println("     update_time DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '更新时间'");
        System.out.println("   ) ENGINE=OLAP");
        System.out.println("   UNIQUE KEY(user_id, analysis_date)");
        System.out.println("   DISTRIBUTED BY HASH(user_id) BUCKETS 8");
        System.out.println("   PROPERTIES (");
        System.out.println("     \"replication_num\" = \"1\",");
        System.out.println("     \"light_schema_change\" = \"true\",");
        System.out.println("     \"store_row_column\" = \"true\"");
        System.out.println("   );");

        System.out.println("   测试插入SQL:");
        System.out.println("   INSERT INTO " + DORIS_DATABASE + "." + DORIS_TABLE + " VALUES (");
        System.out.println("     'test_user_001', '2024-01-01', ");
        System.out.println("     '{\"total_login_days\": 10}', ");
        System.out.println("     '{\"purchase_behavior\": {\"has_purchase\": true}}', ");
        System.out.println("     '{\"most_active_time_slot\": \"evening\"}', ");
        System.out.println("     '[\"有购买用户\", \"夜晚活跃型\"]', ");
        System.out.println("     '{\"total_score\": 85}', ");
        System.out.println("     NOW()");
        System.out.println("   );");
    }

    /**
     * 用户画像分析器 - 保持原有逻辑不变
     */
    private static class UserProfileAnalyzer extends KeyedProcessFunction<String, String, String> {
        private transient MapState<String, DailyBehavior> dailyBehaviorState;
        private transient ValueState<Integer> totalLoginDaysState;
        private transient MapState<String, Integer> timeSlotCountsState;
        private transient ValueState<Long> firstLoginTimeState;
        private transient ValueState<Long> lastLoginTimeState;
        private transient ValueState<Integer> processedCountState;

        @Override
        public void open(Configuration parameters) {
            MapStateDescriptor<String, DailyBehavior> dailyDesc =
                    new MapStateDescriptor<>("daily_behavior_state", String.class, DailyBehavior.class);
            dailyBehaviorState = getRuntimeContext().getMapState(dailyDesc);

            ValueStateDescriptor<Integer> loginDaysDesc =
                    new ValueStateDescriptor<>("total_login_days", Integer.class);
            totalLoginDaysState = getRuntimeContext().getState(loginDaysDesc);

            MapStateDescriptor<String, Integer> timeSlotDesc =
                    new MapStateDescriptor<>("time_slot_counts", String.class, Integer.class);
            timeSlotCountsState = getRuntimeContext().getMapState(timeSlotDesc);

            ValueStateDescriptor<Long> firstLoginDesc =
                    new ValueStateDescriptor<>("first_login_time", Long.class);
            firstLoginTimeState = getRuntimeContext().getState(firstLoginDesc);

            ValueStateDescriptor<Long> lastLoginDesc =
                    new ValueStateDescriptor<>("last_login_time", Long.class);
            lastLoginTimeState = getRuntimeContext().getState(lastLoginDesc);

            ValueStateDescriptor<Integer> processedCountDesc =
                    new ValueStateDescriptor<>("processed_count", Integer.class);
            processedCountState = getRuntimeContext().getState(processedCountDesc);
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
                String timeSlot = getTimeSlot(ts);

                // 获取行为类型
                String opa = obj.getString("opa");
                String logType = obj.getString("log_type");

                BehaviorType behaviorType = classifyBehavior(opa, logType, obj);

                // 更新用户行为画像
                updateUserProfile(date, timeSlot, behaviorType, ts, obj, userId);

                // 基于处理计数输出
                Integer processedCount = processedCountState.value();
                if (processedCount == null) processedCount = 0;
                processedCountState.update(processedCount + 1);

                // 每处理10条记录输出一次用户画像
                if (processedCount % 10 == 0) {
                    JSONObject result = calculateUserProfile(userId, date);
                    out.collect(result.toJSONString());
                }

            } catch (Exception e) {
                System.err.println("用户画像分析错误: " + e.getMessage());
            }
        }

        // 以下保持原有的所有方法不变...
        // classifyBehavior, updateUserProfile, getPageType, calculateUserProfile,
        // analyzeLoginBehavior, analyzePurchaseBehavior, analyzeSearchBehavior,
        // analyzeBrowsingBehavior, analyzeTimePreference, categorizeTimePreference,
        // determineMainPreference, generateUserTags, calculateComprehensiveScore,
        // calculateBehaviorScore, calculateTimeConsistencyScore, getTimeSlot

        // 行为分类方法
        private BehaviorType classifyBehavior(String opa, String logType, JSONObject obj) {
            // 验证order_id的有效性
            String orderId = obj.getString("order_id");
            boolean hasValidOrderId = orderId != null && !orderId.isEmpty() &&
                    !"0".equals(orderId) && !"null".equals(orderId) &&
                    !orderId.matches("^0+$");

            // 1. 明确的购买行为
            if (hasValidOrderId && ("payment".equals(logType) || "order".equals(logType) || "purchase".equals(logType))) {
                return BehaviorType.PURCHASE;
            }

            // 2. 支付相关的明确购买行为
            if ("payment".equals(logType)) {
                return BehaviorType.PURCHASE;
            }

            // 3. 搜索行为
            if ("search".equals(logType)) {
                return BehaviorType.SEARCH;
            }

            // 检查keywords字段
            if (obj.containsKey("keywords")) {
                Object keywords = obj.get("keywords");
                if (keywords != null) {
                    if (keywords instanceof JSONArray && ((JSONArray) keywords).size() > 0) {
                        return BehaviorType.SEARCH;
                    } else if (keywords instanceof String) {
                        String keywordStr = (String) keywords;
                        if (!keywordStr.trim().isEmpty() && !"null".equals(keywordStr)) {
                            return BehaviorType.SEARCH;
                        }
                    }
                }
            }

            // 4. 登录行为
            if ("login".equals(logType) || "register".equals(logType) || "signin".equals(logType)) {
                return BehaviorType.LOGIN;
            }

            // 5. 浏览行为识别
            if (logType != null) {
                String lowerLogType = logType.toLowerCase();
                // 商品相关页面
                if (lowerLogType.contains("product_list") || lowerLogType.contains("product_detail") ||
                        lowerLogType.contains("goods") || lowerLogType.contains("item") ||
                        lowerLogType.contains("catalog") || lowerLogType.contains("mall")) {
                    return BehaviorType.BROWSING;
                }
                // 页面浏览相关
                if (lowerLogType.contains("pageview") || lowerLogType.contains("page_info") ||
                        lowerLogType.contains("view") || lowerLogType.contains("browse") ||
                        lowerLogType.contains("click") || lowerLogType.contains("show") ||
                        lowerLogType.contains("display") || lowerLogType.contains("visit") ||
                        lowerLogType.contains("impression") || lowerLogType.contains("exposure")) {
                    return BehaviorType.BROWSING;
                }
                // 广告和信息相关
                if (lowerLogType.contains("adinfo") || lowerLogType.contains("ad") ||
                        lowerLogType.contains("info") || lowerLogType.contains("list") ||
                        lowerLogType.contains("detail") || lowerLogType.contains("category") ||
                        lowerLogType.contains("content") || lowerLogType.contains("article")) {
                    return BehaviorType.BROWSING;
                }
            }

            // 通过opa识别浏览行为
            if (opa != null) {
                String lowerOpa = opa.toLowerCase();
                // 广告和信息相关
                if (lowerOpa.contains("adinfo") || lowerOpa.contains("pageinfo") ||
                        lowerOpa.contains("info") || lowerOpa.contains("ad") ||
                        lowerOpa.contains("banner") || lowerOpa.contains("promotion")) {
                    return BehaviorType.BROWSING;
                }
                // 商品相关
                if (lowerOpa.contains("product") || lowerOpa.contains("item") ||
                        lowerOpa.contains("goods") || lowerOpa.contains("sku") ||
                        lowerOpa.contains("commodity") || lowerOpa.contains("merchandise")) {
                    return BehaviorType.BROWSING;
                }
                // 页面操作相关
                if (lowerOpa.contains("view") || lowerOpa.contains("browse") ||
                        lowerOpa.contains("click") || lowerOpa.contains("show") ||
                        lowerOpa.contains("display") || lowerOpa.contains("visit") ||
                        lowerOpa.contains("action") || lowerOpa.contains("see") ||
                        lowerOpa.contains("look") || lowerOpa.contains("check") ||
                        lowerOpa.contains("watch") || lowerOpa.contains("read")) {
                    return BehaviorType.BROWSING;
                }
                // 列表和详情相关
                if (lowerOpa.contains("list") || lowerOpa.contains("detail") ||
                        lowerOpa.contains("category") || lowerOpa.contains("home") ||
                        lowerOpa.contains("index") || lowerOpa.contains("main") ||
                        lowerOpa.contains("gallery") || lowerOpa.contains("collection")) {
                    return BehaviorType.BROWSING;
                }
            }

            // 通过字段组合识别浏览行为
            String productId = obj.getString("product_id");
            boolean hasProductId = productId != null && !productId.isEmpty() &&
                    !"0".equals(productId) && !"null".equals(productId);

            if (hasProductId && !hasValidOrderId) {
                return BehaviorType.BROWSING;
            }

            // 页面相关字段检查
            if (obj.containsKey("page_id") || obj.containsKey("page_name") ||
                    obj.containsKey("url") || obj.containsKey("referer") ||
                    obj.containsKey("page_type") || obj.containsKey("view_type") ||
                    obj.containsKey("browser") || obj.containsKey("user_agent")) {
                return BehaviorType.BROWSING;
            }

            // 默认行为：浏览行为
            return BehaviorType.BROWSING;
        }

        private void updateUserProfile(String date, String timeSlot, BehaviorType behaviorType,
                                       long timestamp, JSONObject obj, String userId) throws Exception {
            // 获取或创建当日行为记录
            DailyBehavior dailyBehavior = dailyBehaviorState.get(date);
            boolean isNewDay = (dailyBehavior == null);

            if (isNewDay) {
                dailyBehavior = new DailyBehavior();
                dailyBehavior.date = date;

                Integer loginDays = totalLoginDaysState.value();
                if (loginDays == null) loginDays = 0;
                totalLoginDaysState.update(loginDays + 1);
            }

            // 更新首次和最后登录时间
            Long firstLogin = firstLoginTimeState.value();
            if (firstLogin == null || timestamp < firstLogin) {
                firstLoginTimeState.update(timestamp);
            }
            Long lastLogin = lastLoginTimeState.value();
            if (lastLogin == null || timestamp > lastLogin) {
                lastLoginTimeState.update(timestamp);
            }

            // 更新时间段统计
            Integer timeSlotCount = timeSlotCountsState.get(timeSlot);
            if (timeSlotCount == null) timeSlotCount = 0;
            timeSlotCountsState.put(timeSlot, timeSlotCount + 1);

            // 更新行为统计
            dailyBehavior.loginCount++;

            switch (behaviorType) {
                case PURCHASE:
                    dailyBehavior.hasPurchase = true;
                    dailyBehavior.purchaseCount++;
                    String productId = obj.getString("product_id");
                    if (productId != null) {
                        dailyBehavior.purchasedProducts.add(productId);
                    }
                    break;

                case SEARCH:
                    dailyBehavior.hasSearch = true;
                    dailyBehavior.searchCount++;
                    JSONArray keywords = obj.getJSONArray("keywords");
                    if (keywords != null) {
                        for (int i = 0; i < keywords.size(); i++) {
                            String keyword = keywords.getString(i);
                            if (keyword != null) {
                                dailyBehavior.searchKeywords.add(keyword);
                            }
                        }
                    }
                    break;

                case BROWSING:
                    dailyBehavior.hasBrowsing = true;
                    dailyBehavior.browsingCount++;
                    String pageType = getPageType(obj.getString("opa"), obj.getString("log_type"));
                    if (pageType != null) {
                        dailyBehavior.browsedPages.add(pageType);
                    }
                    break;

                case LOGIN:
                    dailyBehavior.loginActions++;
                    break;
            }

            // 记录登录时间段
            if (dailyBehavior.firstLoginTime == 0 || timestamp < dailyBehavior.firstLoginTime) {
                dailyBehavior.firstLoginTime = timestamp;
            }
            if (timestamp > dailyBehavior.lastLoginTime) {
                dailyBehavior.lastLoginTime = timestamp;
            }

            dailyBehaviorState.put(date, dailyBehavior);
        }

        // 优化页面类型识别
        private String getPageType(String opa, String logType) {
            if (opa == null && logType == null) return "未知页面";

            // 优先根据log_type识别
            if (logType != null) {
                String lowerLogType = logType.toLowerCase();
                switch (lowerLogType) {
                    case "product_list": return "商品列表页";
                    case "product_detail": return "商品详情页";
                    case "adinfo": return "广告信息页";
                    case "pageview": return "页面浏览";
                    case "ad_click": return "广告点击页";
                    case "category": return "分类页";
                    case "home": return "首页";
                    case "index": return "首页";
                    case "content": return "内容页";
                    case "article": return "文章页";
                }

                if (lowerLogType.contains("product")) return "商品相关页面";
                if (lowerLogType.contains("ad")) return "广告页面";
                if (lowerLogType.contains("list")) return "列表页面";
                if (lowerLogType.contains("detail")) return "详情页面";
            }

            // 其次根据opa识别
            if (opa != null) {
                String lowerOpa = opa.toLowerCase();
                switch (lowerOpa) {
                    case "adinfo": return "广告信息页";
                    case "pageinfo": return "页面信息";
                    case "product": return "商品页";
                    case "item": return "商品页";
                    case "view": return "查看页";
                    case "browse": return "浏览页";
                    case "click": return "点击页";
                    case "action": return "交互页面";
                    case "list": return "列表页";
                    case "detail": return "详情页";
                    case "category": return "分类页";
                    case "home": return "首页";
                    case "index": return "首页";
                }

                if (lowerOpa.contains("ad")) return "广告相关页面";
                if (lowerOpa.contains("product")) return "商品相关页面";
                if (lowerOpa.contains("list")) return "列表页面";
                if (lowerOpa.contains("view")) return "浏览页面";
            }

            // 组合识别
            if (opa != null && logType != null) {
                return opa + "_" + logType;
            }

            return opa != null ? opa : (logType != null ? logType : "未知页面");
        }

        private JSONObject calculateUserProfile(String userId, String currentDate) throws Exception {
            JSONObject result = new JSONObject();

            // ES文档基础信息
            result.put("user_id", userId);
            result.put("analysis_date", currentDate);
            result.put("update_time", new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date()));
            result.put("doc_type", "user_profile");

            // 📅 登录行为分析
            JSONObject loginBehavior = analyzeLoginBehavior();
            result.put("login_behavior", loginBehavior);

            // 🎯 行为特征分析
            JSONObject behaviorFeatures = new JSONObject();
            behaviorFeatures.put("purchase_behavior", analyzePurchaseBehavior());
            behaviorFeatures.put("search_behavior", analyzeSearchBehavior());
            behaviorFeatures.put("browsing_behavior", analyzeBrowsingBehavior());
            result.put("behavior_features", behaviorFeatures);

            // ⏰ 时间段偏好分析
            JSONObject timePreference = analyzeTimePreference();
            result.put("time_preference", timePreference);

            // 🏷️ 用户标签体系
            JSONArray userTags = generateUserTags(
                    behaviorFeatures.getJSONObject("purchase_behavior"),
                    behaviorFeatures.getJSONObject("search_behavior"),
                    behaviorFeatures.getJSONObject("browsing_behavior"),
                    timePreference
            );
            result.put("user_tags", userTags);

            // 📊 综合评分
            JSONObject comprehensiveScore = calculateComprehensiveScore(loginBehavior, behaviorFeatures, timePreference);
            result.put("comprehensive_score", comprehensiveScore);

            return result;
        }

        // 登录行为分析
        private JSONObject analyzeLoginBehavior() throws Exception {
            JSONObject loginBehavior = new JSONObject();
            Integer totalLoginDays = totalLoginDaysState.value();
            loginBehavior.put("total_login_days", totalLoginDays != null ? totalLoginDays : 0);

            // 登录日期列表
            JSONArray loginDates = new JSONArray();
            List<String> sortedDates = new ArrayList<>();
            for (String date : dailyBehaviorState.keys()) {
                sortedDates.add(date);
            }
            Collections.sort(sortedDates);
            loginDates.addAll(sortedDates);
            loginBehavior.put("login_dates", loginDates);

            // 用户生命周期
            Long firstLogin = firstLoginTimeState.value();
            Long lastLogin = lastLoginTimeState.value();
            if (firstLogin != null && lastLogin != null) {
                long userLifetimeDays = (lastLogin - firstLogin) / (1000 * 60 * 60 * 24) + 1;
                loginBehavior.put("user_lifetime_days", userLifetimeDays);

                if (totalLoginDays != null && userLifetimeDays > 0) {
                    double loginFrequency = (double) totalLoginDays / userLifetimeDays * 100;
                    loginBehavior.put("login_frequency_percent", String.format("%.1f", loginFrequency));
                }
            } else {
                loginBehavior.put("user_lifetime_days", 0);
                loginBehavior.put("login_frequency_percent", "0.0");
            }

            return loginBehavior;
        }

        // 购买行为分析
        private JSONObject analyzePurchaseBehavior() throws Exception {
            JSONObject purchaseAnalysis = new JSONObject();
            int totalPurchaseDays = 0;
            int totalPurchases = 0;
            Set<String> allPurchasedProducts = new HashSet<>();

            for (String date : dailyBehaviorState.keys()) {
                DailyBehavior behavior = dailyBehaviorState.get(date);
                if (behavior.hasPurchase) {
                    totalPurchaseDays++;
                    totalPurchases += behavior.purchaseCount;
                    allPurchasedProducts.addAll(behavior.purchasedProducts);
                }
            }

            purchaseAnalysis.put("has_purchase_behavior", totalPurchaseDays > 0);
            purchaseAnalysis.put("total_purchase_days", totalPurchaseDays);
            purchaseAnalysis.put("total_purchase_count", totalPurchases);
            purchaseAnalysis.put("unique_purchased_products", allPurchasedProducts.size());
            purchaseAnalysis.put("purchase_rate", totalPurchaseDays > 0 ? "有购买" : "无购买");

            return purchaseAnalysis;
        }

        // 搜索行为分析
        private JSONObject analyzeSearchBehavior() throws Exception {
            JSONObject searchAnalysis = new JSONObject();
            int totalSearchDays = 0;
            int totalSearches = 0;
            Set<String> allSearchKeywords = new HashSet<>();

            for (String date : dailyBehaviorState.keys()) {
                DailyBehavior behavior = dailyBehaviorState.get(date);
                if (behavior.hasSearch) {
                    totalSearchDays++;
                    totalSearches += behavior.searchCount;
                    allSearchKeywords.addAll(behavior.searchKeywords);
                }
            }

            searchAnalysis.put("has_search_behavior", totalSearchDays > 0);
            searchAnalysis.put("total_search_days", totalSearchDays);
            searchAnalysis.put("total_search_count", totalSearches);
            searchAnalysis.put("unique_search_keywords", allSearchKeywords.size());

            String searchIntensity;
            if (totalSearches == 0) {
                searchIntensity = "无搜索";
            } else if (totalSearches > 10) {
                searchIntensity = "高频搜索";
            } else if (totalSearches > 3) {
                searchIntensity = "中频搜索";
            } else {
                searchIntensity = "低频搜索";
            }
            searchAnalysis.put("search_intensity", searchIntensity);

            return searchAnalysis;
        }

        // 浏览行为分析
        private JSONObject analyzeBrowsingBehavior() throws Exception {
            JSONObject browsingAnalysis = new JSONObject();
            int totalBrowsingDays = 0;
            int totalBrowsing = 0;
            Set<String> allBrowsedPages = new HashSet<>();

            for (String date : dailyBehaviorState.keys()) {
                DailyBehavior behavior = dailyBehaviorState.get(date);
                if (behavior.hasBrowsing) {
                    totalBrowsingDays++;
                    totalBrowsing += behavior.browsingCount;
                    allBrowsedPages.addAll(behavior.browsedPages);
                }
            }

            browsingAnalysis.put("has_browsing_behavior", totalBrowsingDays > 0);
            browsingAnalysis.put("total_browsing_days", totalBrowsingDays);
            browsingAnalysis.put("total_browsing_count", totalBrowsing);
            browsingAnalysis.put("unique_browsed_pages", allBrowsedPages.size());

            String browsingDiversity;
            if (totalBrowsingDays == 0) {
                browsingDiversity = "无浏览行为";
            } else if (allBrowsedPages.size() > 10) {
                browsingDiversity = "广泛浏览";
            } else if (allBrowsedPages.size() > 5) {
                browsingDiversity = "中等浏览";
            } else {
                browsingDiversity = "专注浏览";
            }
            browsingAnalysis.put("browsing_diversity", browsingDiversity);

            return browsingAnalysis;
        }

        // 时间段偏好分析
        private JSONObject analyzeTimePreference() throws Exception {
            JSONObject timePreference = new JSONObject();
            JSONObject timeSlotDistribution = new JSONObject();
            int totalTimeSlots = 0;

            Map<String, Integer> slotCounts = new HashMap<>();
            for (String timeSlot : timeSlotCountsState.keys()) {
                Integer count = timeSlotCountsState.get(timeSlot);
                if (count != null) {
                    timeSlotDistribution.put(timeSlot, count);
                    slotCounts.put(timeSlot, count);
                    totalTimeSlots += count;
                }
            }

            timePreference.put("time_slot_distribution", timeSlotDistribution);

            if (totalTimeSlots > 0) {
                String mostActiveTimeSlot = "unknown";
                int maxCount = 0;
                for (Map.Entry<String, Integer> entry : slotCounts.entrySet()) {
                    if (entry.getValue() > maxCount) {
                        maxCount = entry.getValue();
                        mostActiveTimeSlot = entry.getKey();
                    }
                }
                timePreference.put("most_active_time_slot", mostActiveTimeSlot);

                JSONObject timePreferenceCategory = categorizeTimePreference(timeSlotDistribution, totalTimeSlots);
                timePreference.put("preference_category", timePreferenceCategory);
            } else {
                timePreference.put("most_active_time_slot", "无活跃");
                JSONObject emptyPreference = new JSONObject();
                emptyPreference.put("morning_rate", "0.0%");
                emptyPreference.put("afternoon_rate", "0.0%");
                emptyPreference.put("evening_rate", "0.0%");
                emptyPreference.put("dawn_rate", "0.0%");
                emptyPreference.put("main_preference", "无活跃");
                timePreference.put("preference_category", emptyPreference);
            }

            return timePreference;
        }

        // 时间段偏好分类
        private JSONObject categorizeTimePreference(JSONObject timeDistribution, int totalSlots) {
            JSONObject preference = new JSONObject();

            if (totalSlots == 0) {
                preference.put("morning_rate", "0.0%");
                preference.put("afternoon_rate", "0.0%");
                preference.put("evening_rate", "0.0%");
                preference.put("dawn_rate", "0.0%");
                preference.put("main_preference", "无活跃");
                return preference;
            }

            int morning = timeDistribution.getIntValue("morning");
            int morningNoon = timeDistribution.getIntValue("noon");
            int afternoon = timeDistribution.getIntValue("afternoon");
            int evening = timeDistribution.getIntValue("evening");
            int night = timeDistribution.getIntValue("night");
            int dawn = timeDistribution.getIntValue("dawn");

            int morningTotal = morning + morningNoon;
            int afternoonTotal = afternoon;
            int eveningTotal = evening + night;
            int dawnTotal = dawn;

            double morningRate = (double) morningTotal / totalSlots * 100;
            double afternoonRate = (double) afternoonTotal / totalSlots * 100;
            double eveningRate = (double) eveningTotal / totalSlots * 100;
            double dawnRate = (double) dawnTotal / totalSlots * 100;

            double totalRate = morningRate + afternoonRate + eveningRate + dawnRate;
            if (Math.abs(totalRate - 100.0) > 0.1) {
                morningRate = morningRate * 100 / totalRate;
                afternoonRate = afternoonRate * 100 / totalRate;
                eveningRate = eveningRate * 100 / totalRate;
                dawnRate = dawnRate * 100 / totalRate;
            }

            preference.put("morning_rate", String.format("%.1f%%", morningRate));
            preference.put("afternoon_rate", String.format("%.1f%%", afternoonRate));
            preference.put("evening_rate", String.format("%.1f%%", eveningRate));
            preference.put("dawn_rate", String.format("%.1f%%", dawnRate));

            String mainPreference = determineMainPreference(morningRate, afternoonRate, eveningRate, dawnRate);
            preference.put("main_preference", mainPreference);

            return preference;
        }

        private String determineMainPreference(double morningRate, double afternoonRate,
                                               double eveningRate, double dawnRate) {
            double maxRate = Math.max(Math.max(morningRate, afternoonRate),
                    Math.max(eveningRate, dawnRate));

            if (maxRate < 35) {
                return "均衡活跃型";
            }

            if (maxRate == morningRate && morningRate > 35) {
                return "早晨活跃型";
            } else if (maxRate == afternoonRate && afternoonRate > 35) {
                return "下午活跃型";
            } else if (maxRate == eveningRate && eveningRate > 35) {
                return "夜晚活跃型";
            } else if (maxRate == dawnRate && dawnRate > 20) {
                return "深夜活跃型";
            }

            return "均衡活跃型";
        }

        // 生成用户标签
        private JSONArray generateUserTags(JSONObject purchase, JSONObject search,
                                           JSONObject browsing, JSONObject timePreference) {
            JSONArray tags = new JSONArray();

            if (purchase.getBooleanValue("has_purchase_behavior")) {
                tags.add("有购买用户");
                if (purchase.getIntValue("total_purchase_count") > 5) {
                    tags.add("高频购买用户");
                }
            }

            if (search.getBooleanValue("has_search_behavior")) {
                tags.add("搜索活跃用户");
                if (search.getIntValue("total_search_count") > 10) {
                    tags.add("重度搜索用户");
                }
            } else {
                tags.add("无搜索用户");
            }

            String browsingDiversity = browsing.getString("browsing_diversity");
            if ("广泛浏览".equals(browsingDiversity)) {
                tags.add("广泛浏览用户");
            } else if ("中等浏览".equals(browsingDiversity)) {
                tags.add("中等浏览用户");
            } else if ("专注浏览".equals(browsingDiversity)) {
                tags.add("专注浏览用户");
            } else if ("无浏览行为".equals(browsingDiversity)) {
                tags.add("无浏览用户");
            }

            String timePref = timePreference.getJSONObject("preference_category").getString("main_preference");
            tags.add(timePref);

            int totalBehaviors = 0;
            if (purchase.getBooleanValue("has_purchase_behavior")) totalBehaviors++;
            if (search.getBooleanValue("has_search_behavior")) totalBehaviors++;
            if (browsing.getBooleanValue("has_browsing_behavior")) totalBehaviors++;

            if (totalBehaviors == 3) {
                tags.add("全行为用户");
            } else if (totalBehaviors >= 2) {
                tags.add("多行为用户");
            } else if (totalBehaviors == 1) {
                tags.add("单一行为用户");
            } else {
                tags.add("无行为用户");
            }

            return tags;
        }

        // 综合评分计算
        private JSONObject calculateComprehensiveScore(JSONObject login, JSONObject behavior, JSONObject time) {
            JSONObject score = new JSONObject();

            int loginScore = Math.min(login.getIntValue("total_login_days") * 10, 100);
            int behaviorScore = calculateBehaviorScore(behavior);
            int timeScore = calculateTimeConsistencyScore(time);

            int totalScore = (loginScore + behaviorScore + timeScore) / 3;

            score.put("login_score", loginScore);
            score.put("behavior_score", behaviorScore);
            score.put("time_consistency_score", timeScore);
            score.put("total_score", totalScore);
            score.put("user_level", totalScore >= 80 ? "钻石用户" : totalScore >= 60 ? "黄金用户" : totalScore >= 40 ? "白银用户" : "青铜用户");

            return score;
        }

        private int calculateBehaviorScore(JSONObject behavior) {
            int score = 0;
            JSONObject purchase = behavior.getJSONObject("purchase_behavior");
            JSONObject search = behavior.getJSONObject("search_behavior");
            JSONObject browsing = behavior.getJSONObject("browsing_behavior");

            if (purchase.getBooleanValue("has_purchase_behavior")) score += 40;
            if (search.getBooleanValue("has_search_behavior")) score += 30;
            if (browsing.getBooleanValue("has_browsing_behavior")) score += 30;

            return Math.min(score, 100);
        }

        private int calculateTimeConsistencyScore(JSONObject time) {
            JSONObject distribution = time.getJSONObject("time_slot_distribution");
            int total = 0;
            for (String key : distribution.keySet()) {
                total += distribution.getIntValue(key);
            }

            if (total == 0) return 0;

            double entropy = 0.0;
            for (String key : distribution.keySet()) {
                double p = (double) distribution.getIntValue(key) / total;
                if (p > 0) {
                    entropy -= p * Math.log(p);
                }
            }

            return (int) Math.max(0, 100 - entropy * 20);
        }

        // 时间段划分
        private String getTimeSlot(long timestamp) {
            Calendar cal = Calendar.getInstance();
            cal.setTimeInMillis(timestamp);
            int hour = cal.get(Calendar.HOUR_OF_DAY);

            if (hour >= 5 && hour < 9) {
                return "morning";
            } else if (hour >= 9 && hour < 14) {
                return "noon";
            } else if (hour >= 14 && hour < 18) {
                return "afternoon";
            } else if (hour >= 18 && hour < 22) {
                return "evening";
            } else if (hour >= 22) {
                return "night";
            } else if (hour >= 0 && hour < 2) {
                return "night";
            } else {
                return "dawn";
            }
        }

        // 行为类型枚举
        private enum BehaviorType {
            LOGIN, PURCHASE, SEARCH, BROWSING
        }

        // 每日行为记录类
        private static class DailyBehavior {
            String date;
            int loginCount = 0;
            int loginActions = 0;
            long firstLoginTime = 0;
            long lastLoginTime = 0;

            boolean hasPurchase = false;
            boolean hasSearch = false;
            boolean hasBrowsing = false;

            int purchaseCount = 0;
            int searchCount = 0;
            int browsingCount = 0;

            Set<String> purchasedProducts = new HashSet<>();
            Set<String> searchKeywords = new HashSet<>();
            Set<String> browsedPages = new HashSet<>();
        }
    }
}