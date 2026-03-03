package com.stz.example;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.stz.PayOrderDO;
import com.ververica.cdc.connectors.mysql.source.MySqlSource;
import com.ververica.cdc.connectors.mysql.table.StartupOptions;
import com.ververica.cdc.debezium.JsonDebeziumDeserializationSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.configuration.WebOptions;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

/**
 * 实时统计商户交易金额
 * 支持支付成功(state=2)和退款(state=5)的场景
 * 
 * state说明：
 * - 0: 订单生成
 * - 1: 支付中
 * - 2: 支付成功 (计入统计)
 * - 3: 支付失败
 * - 4: 已撤销
 * - 5: 已退款 (从统计中扣除)
 * - 6: 订单关闭
 */
public class OrderGroupExample {

    public static void main(String[] args) throws Exception {

        Configuration conf = new Configuration();
        conf.setBoolean(WebOptions.SUBMIT_ENABLE, true);
        conf.setInteger(RestOptions.PORT, 8082);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironmentWithWebUI(conf);

        // CDC 必须开启 Checkpoint
        env.enableCheckpointing(10000);

        MySqlSource<String> mySqlSource = MySqlSource.<String>builder()
                .hostname("8.140.55.76")
                .port(3306)
                .databaseList("hy_unipay")
                .tableList("hy_unipay.t_pay_order")
                .username("canal")
                .password("Canal@123456")
                .serverTimeZone("Asia/Shanghai")
                .deserializer(new JsonDebeziumDeserializationSchema())
                .startupOptions(StartupOptions.initial())
                .build();

        // 读取并解析数据
        DataStream<PayOrderDO> orderStream = env.fromSource(mySqlSource, WatermarkStrategy.noWatermarks(), "MySQL-CDC")
                .setParallelism(1)
                .map(new MapFunction<String, PayOrderDO>() {
                    @Override
                    public PayOrderDO map(String jsonStr) throws Exception {
                        JSONObject fullJson = JSON.parseObject(jsonStr);
                        JSONObject data = fullJson.getJSONObject("after");
                        
                        // DELETE操作时，从before字段获取数据
                        if ("d".equals(fullJson.getString("op"))) {
                            data = fullJson.getJSONObject("before");
                        }

                        PayOrderDO order = data.toJavaObject(PayOrderDO.class);
                        order.setOp(fullJson.getString("op"));
                        return order;
                    }
                });

        // 过滤并计算实际金额
        // 支付成功(state=2)时金额为正，退款(state=5)时金额为负
        SingleOutputStreamOperator<PayOrderDO> validOrders = orderStream
                .filter(order -> {
                    Integer state = order.getState();
                    Long amount = order.getAmount();
                    // 只关心支付成功(2)和已退款(5)状态，且金额大于0
                    return state != null && (state == 2 || state == 5) && amount != null && amount > 0;
                })
                .map(order -> {
                    // 已退款状态时，金额设为负数，这样在聚合时会自动扣除
                    if (order.getState() == 5) {
                        order.setAmount(-order.getAmount());
                    }
                    return order;
                });

        // 按商户号分组，统计订单金额
        SingleOutputStreamOperator<Tuple2<String, Long>> merchantStats = validOrders
                .keyBy(PayOrderDO::getMchNo)
                .window(TumblingProcessingTimeWindows.of(Time.minutes(1)))
                .aggregate(
                        new AggregateFunction<PayOrderDO, Long, Long>() {
                            @Override
                            public Long createAccumulator() {
                                return 0L;
                            }

                            @Override
                            public Long add(PayOrderDO order, Long accumulator) {
                                // 直接相加，退款时amount已是负数
                                return accumulator + order.getAmount();
                            }

                            @Override
                            public Long getResult(Long accumulator) {
                                return accumulator;
                            }

                            @Override
                            public Long merge(Long a, Long b) {
                                return a + b;
                            }
                        },
                        new ProcessWindowFunction<Long, Tuple2<String, Long>, String, TimeWindow>() {
                            @Override
                            public void process(String mchNo, Context context,
                                              Iterable<Long> amounts, Collector<Tuple2<String, Long>> out) {
                                Long totalAmount = amounts.iterator().next();
                                // 只输出金额大于0的结果，避免输出为负的统计
                                if (totalAmount > 0) {
                                    out.collect(Tuple2.of(mchNo, totalAmount));
                                }
                            }
                        }
                );

        // 输出统计结果
        merchantStats.print("【商户订单金额统计】");

        env.execute("商户订单金额实时统计");
    }
}
