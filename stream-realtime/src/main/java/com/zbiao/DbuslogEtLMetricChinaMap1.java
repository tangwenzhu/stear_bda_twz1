package com.zbiao;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple9;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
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
import java.util.Date;

/**
 * 生成地区信息报表，包含pt、region、province、isp等字段
 */
public class DbuslogEtLMetricChinaMap1 {

    private static final String KAFKA_BOTSTRAP_SERVERS = "172.23.14.62:9092";
    private static final String KAFKA_LOG_TOPIC = "realtime_v3_logs";

    // 数据库配置
    private static final String DB_HOST = "172.23.14.62:9030";
    private static final String DB_DATABASE = "log_analysis";
    private static final String DB_TABLE = "province_daily_visits_v";
    private static final String DB_USERNAME = "root";
    private static final String DB_PASSWORD = "";

    public static void main(String[] args) throws Exception {
        System.setProperty("HADOOP_USER_NAME", "root");

        // 初始化Flink执行环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.setRestartStrategy(RestartStrategies.noRestart());

        // 测试数据库连接
        if (!testDbConnection()) {
            System.err.println("❌ 数据库连接测试失败");
            return;
        }

        // 1️⃣ 读取Kafka数据
        DataStreamSource<String> originKafkaLogDs = env.fromSource(
                KafkaUtils.buildKafkaSecureSource(KAFKA_BOTSTRAP_SERVERS, KAFKA_LOG_TOPIC,
                        new Date().toString(), OffsetsInitializer.earliest()),
                WaterMarkUtils.publicAssignWatermarkStrategy("ts", 5L),
                "_log_kafka_source_realtime_v3_logs"
        );

        // 2️⃣ 解析日志：提取所需字段（现在使用Tuple9，增加运营商字段）
        SingleOutputStreamOperator<Tuple9<String, String, String, String, String, String, String, String, Long>> regionInfoDs =
                originKafkaLogDs.flatMap(new RichFlatMapFunction<String,
                        Tuple9<String, String, String, String, String, String, String, String, Long>>() {

                    private transient SimpleDateFormat dateFormat;
                    private transient SimpleDateFormat ptFormat;

                    @Override
                    public void open(Configuration parameters) {
                        dateFormat = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
                        ptFormat = new SimpleDateFormat("yyyyMMdd");
                    }

                    @Override
                    public void flatMap(String json,
                                        Collector<Tuple9<String, String, String, String, String, String, String, String, Long>> out) {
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

                            // 使用IpUtils解析IP地址获取地区信息和运营商
                            String country = IpUtils.getCountry(ip);
                            String province = IpUtils.getProvince(ip);
                            String city = IpUtils.getCity(ip);
                            String district = IpUtils.getDistrict(ip);
                            String isp = IpUtils.getISP(ip); // 新增：获取运营商

                            // 过滤省份为空的数据
                            if (province == null || province.isEmpty() || "未知地区".equals(province)) {
                                return;
                            }

                            // 过滤运营商：只保留三大运营商（中国电信、中国联通、中国移动）
                            if (!isMajorISP(isp)) {
                                System.out.println("🚫 过滤非主流运营商: " + ip + " -> " + isp);
                                return;
                            }

                            // 确定region（通常国家/地区级别）
                            String region = "中国".equals(country) ? "中国" : "海外";

                            // 处理时间戳和pt分区
                            long ts = obj.getLongValue("ts");
                            int len = String.valueOf(ts).length();
                            if (len == 10) ts *= 1000L;
                            else if (len == 16) ts /= 1000L;

                            Date logDate = new Date(ts);
                            String pt = ptFormat.format(logDate);
                            String regionRaw = country + "_" + province + "_" + city;

                            // 获取日志类型
                            String type = obj.getString("type");
                            if (type == null) {
                                type = "unknown";
                            }

                            // 标记是否为异常IP
                            String abnormal = (isPrivateIp(ip) || "未知地区".equals(province)) ? "1" : "0";

                            // 输出结果：pt, region, province, city, type, district, region_raw, isp, count
                            // 注意：字段顺序与建表语句完全一致
                            out.collect(Tuple9.of(pt, region, province, city, type, district, regionRaw, isp, 1L));

                            System.out.println("📍 IP解析: " + ip + " -> " + province + "," + city +
                                    " | 运营商: " + isp + " | 日期: " + dateFormat.format(logDate));

                        } catch (Exception e) {
                            System.err.println("解析日志错误: " + e.getMessage() + "，数据: " + json);
                        }
                    }
                }).returns(Types.TUPLE(
                        Types.STRING,  // pt
                        Types.STRING,  // region
                        Types.STRING,  // province
                        Types.STRING,  // city
                        Types.STRING,  // type (调整到district之前)
                        Types.STRING,  // district
                        Types.STRING,  // region_raw
                        Types.STRING,  // isp (新增)
                        Types.LONG     // count
                ));

        // 3️⃣ 按关键字段分组（包含运营商字段）
        KeyedStream<Tuple9<String, String, String, String, String, String, String, String, Long>, String> keyed =
                regionInfoDs.keyBy(t -> t.f0 + "_" + t.f1 + "_" + t.f2 + "_" + t.f3 + "_" + t.f4 + "_" + t.f7);

        // 4️⃣ 统计访问量
        SingleOutputStreamOperator<String> regionReportStream = keyed.process(
                new KeyedProcessFunction<String,
                        Tuple9<String, String, String, String, String, String, String, String, Long>, String>() {

                    private transient MapState<String, Long> countState;

                    @Override
                    public void open(Configuration parameters) {
                        MapStateDescriptor<String, Long> desc =
                                new MapStateDescriptor<>("region_counts", Types.STRING, Types.LONG);
                        countState = getRuntimeContext().getMapState(desc);
                    }

                    @Override
                    public void processElement(
                            Tuple9<String, String, String, String, String, String, String, String, Long> value,
                            Context ctx, Collector<String> out) throws Exception {

                        String pt = value.f0;
                        String region = value.f1;
                        String province = value.f2;
                        String city = value.f3;
                        String type = value.f4;      // type在district之前
                        String district = value.f5;
                        String regionRaw = value.f6;
                        String isp = value.f7;       // 运营商

                        // 构建唯一键（包含运营商）
                        String key = pt + "_" + region + "_" + province + "_" + city + "_" + type + "_" + isp;

                        // 更新计数
                        Long currentCount = countState.get(key);
                        if (currentCount == null) currentCount = 0L;
                        long newCount = currentCount + 1;
                        countState.put(key, newCount);

                        // 标记是否为异常
                        String abnormal = "未知地区".equals(province) ? "1" : "0";

                        // 构建结果JSON - 字段顺序与建表语句完全一致
                        JSONObject result = new JSONObject();
                        result.put("pt", pt);
                        result.put("region", region);
                        result.put("province", province);
                        result.put("city", city);
                        result.put("type", type);        // type在district之前
                        result.put("district", district);
                        result.put("count", newCount);
                        result.put("abnormal", abnormal);
                        result.put("region_raw", regionRaw);
                        result.put("isp", isp);          // 新增运营商字段
                        result.put("ip", "");

                        out.collect(result.toJSONString());

                        System.out.println("📊 地区统计更新: " + province + "," + city +
                                " | 类型: " + type + " | 运营商: " + isp + " | 计数: " + newCount);
                    }
                });

        // 5️⃣ 输出到控制台
        regionReportStream.print().name("地区信息报表数据");

        // 6️⃣ 写入数据库 - 字段顺序与建表语句完全一致
        regionReportStream.addSink(
                JdbcSink.sink(
                        "INSERT INTO " + DB_TABLE +
                                " (pt, region, province, city, type, district, count, abnormal, region_raw, isp, ip) " +
                                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (statement, jsonStr) -> {
                            try {
                                JSONObject obj = JSON.parseObject(jsonStr);

                                // 字段顺序必须与建表语句完全一致
                                statement.setString(1, obj.getString("pt"));
                                statement.setString(2, obj.getString("region"));
                                statement.setString(3, obj.getString("province"));
                                statement.setString(4, obj.getString("city"));
                                statement.setString(5, obj.getString("type"));      // type在district之前
                                statement.setString(6, obj.getString("district"));
                                statement.setLong(7, obj.getLongValue("count"));
                                statement.setString(8, obj.getString("abnormal"));
                                statement.setString(9, obj.getString("region_raw"));
                                statement.setString(10, obj.getString("isp"));      // 新增运营商字段
                                statement.setString(11, obj.getString("ip"));

                                System.out.println("✅ 准备写入数据: " + obj.getString("province") + "," + obj.getString("city") +
                                        " | 运营商: " + obj.getString("isp") + " | 计数: " + obj.getLongValue("count"));

                            } catch (Exception e) {
                                System.err.println("❌ 写入错误: " + e.getMessage());
                                System.err.println("错误数据: " + jsonStr);
                                e.printStackTrace();
                            }
                        },
                        JdbcExecutionOptions.builder()
                                .withBatchSize(100)
                                .withBatchIntervalMs(3000)
                                .withMaxRetries(3)
                                .build(),
                        new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                                .withUrl("jdbc:mysql://" + DB_HOST + "/" + DB_DATABASE +
                                        "?useUnicode=true&characterEncoding=utf-8&useSSL=false&serverTimezone=Asia/Shanghai")
                                .withDriverName("com.mysql.cj.jdbc.Driver")
                                .withUsername(DB_USERNAME)
                                .withPassword(DB_PASSWORD)
                                .build()
                )
        ).name("地区信息报表数据Sink").setParallelism(1);

        System.out.println("🚀 启动地区信息报表生成任务...");
        env.execute("地区信息报表生成 (含运营商字段)");
    }

    /**
     * 判断是否为主流运营商（只保留中国电信、中国联通、中国移动）
     */
    private static boolean isMajorISP(String isp) {
        if (isp == null || isp.isEmpty()) {
            return false;
        }

        // 只保留三大运营商
        return isp.contains("中国电信") ||
                isp.contains("中国联通") ||
                isp.contains("中国移动") ||
                isp.equals("电信") ||
                isp.equals("联通") ||
                isp.equals("移动");
    }

    /**
     * 自定义判断内网IP的方法
     */
    private static boolean isPrivateIp(String ip) {
        try {
            String[] parts = ip.split("\\.");
            if (parts.length != 4) {
                return false;
            }
            int ip1 = Integer.parseInt(parts[0]);
            int ip2 = Integer.parseInt(parts[1]);

            // A类内网
            if (ip1 == 10) {
                return true;
            }
            // B类内网
            if (ip1 == 172 && ip2 >= 16 && ip2 <= 31) {
                return true;
            }
            // C类内网
            if (ip1 == 192 && ip2 == 168) {
                return true;
            }
            return false;
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * 测试数据库连接
     */
    private static boolean testDbConnection() {
        String url = "jdbc:mysql://" + DB_HOST + "/" + DB_DATABASE +
                "?useUnicode=true&characterEncoding=utf-8&useSSL=false&serverTimezone=Asia/Shanghai";

        try (Connection connection = DriverManager.getConnection(url, DB_USERNAME, DB_PASSWORD)) {
            System.out.println("✅ 数据库连接测试成功");
            return true;
        } catch (Exception e) {
            System.err.println("❌ 数据库连接测试失败: " + e.getMessage());
            e.printStackTrace();
            return false;
        }
    }
}