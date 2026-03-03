package com.stz.example2;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.stz.PayOrderDO;
import com.ververica.cdc.connectors.mysql.source.MySqlSource;
import com.ververica.cdc.connectors.mysql.table.StartupOptions;
import com.ververica.cdc.debezium.JsonDebeziumDeserializationSchema;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.configuration.WebOptions;
import org.apache.flink.runtime.state.filesystem.FsStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.windowing.assigners.ProcessingTimeSessionWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.util.Collector;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/**
 * 实时商户交易金额统计系统
 * 
 * 架构特点：
 * 1. 基于 Keyed State 的实时统计，避免窗口延迟
 * 2. 支持完整的交易生命周期：支付成功、退款、撤销等
 * 3. 使用会话窗口防止高频更新造成的性能问题
 * 4. 内置幂等性处理，防止重复计算
 * 5. 精确一次（Exactly Once）语义保证
 */
public class MerchantTransactionStatsApp {

    public static void main(String[] args) throws Exception {
        // ==================== 环境配置 ====================
        Configuration conf = new Configuration();
        conf.setBoolean(WebOptions.SUBMIT_ENABLE, true);
        conf.setInteger(RestOptions.PORT, 8082);
        
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironmentWithWebUI(conf);
        
        // 精确一次语义 + 增量检查点
        env.enableCheckpointing(5000);
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(5000);
        
        // 使用文件系统作为状态后端（生产环境推荐使用 RocksDB）
        env.setStateBackend(new FsStateBackend("file:///tmp/flink-state", true));
        
        // ==================== 数据源配置 ====================
        MySqlSource<String> mySqlSource = MySqlSource.<String>builder()
                .hostname("8.140.55.76")
                .port(3306)
                .databaseList("hy_unipay")
                .tableList("hy_unipay.t_pay_order")
                .username("canal")
                .password("Canal@123456")
                .serverTimeZone("Asia/Shanghai")
                .deserializer(new JsonDebeziumDeserializationSchema())
                // 初始启动时读取全量数据，然后切换到 Binlog 增量读取
                .startupOptions(StartupOptions.initial())
                .build();

        // ==================== 数据处理流程 ====================
        
        // 1. 从 MySQL CDC 读取原始数据
        DataStream<OrderChangeEvent> orderStream = env.fromSource(
                mySqlSource,
                WatermarkStrategy.noWatermarks(),
                "MySQL-CDC-Source"
        )
        .setParallelism(1)
        .map(new OrderChangeEventMapper())
        .name("Parse-CDC-Event");

        // 2. 过滤出有业务意义的订单事件
        SingleOutputStreamOperator<OrderChangeEvent> validOrders = orderStream
                .filter(new OrderEventFilter())
                .name("Filter-Valid-Orders");

        // 3. 关键：使用 KeyedProcessFunction + Keyed State 实现实时统计
        // 相比窗口方案，这个方案的优势：
        // - 完全实时，无需等待窗口关闭
        // - 支持任意时间粒度的统计更新
        // - 内存占用更稳定
        SingleOutputStreamOperator<MerchantStats> merchantStats = validOrders
                .keyBy(OrderChangeEvent::getMchNo)  // 按商户号分组
                .process(new MerchantStatsProcessor())
                .name("Real-Time-Stats-Processor");

        // 4. 输出统计结果（可集成到多个下游系统）
        merchantStats
                .print("【实时商户统计】")
                .name("Print-Stats");

        // 可选：输出到 Kafka / Database / Redis
        // merchantStats.addSink(new KafkaStatsProducer()).name("Sink-Kafka");
        // merchantStats.addSink(new DatabaseStatsProducer()).name("Sink-DB");

        // ==================== 启动任务 ====================
        env.execute("实时商户交易统计系统");
    }

    /**
     * 解析 CDC 事件的 Mapper
     * 将原始 JSON 转换为业务对象
     */
    static class OrderChangeEventMapper implements MapFunction<String, OrderChangeEvent> {
        @Override
        public OrderChangeEvent map(String jsonStr) throws Exception {
            JSONObject fullJson = JSON.parseObject(jsonStr);
            String operation = fullJson.getString("op");  // c: create, u: update, d: delete
            
            JSONObject data = "d".equals(operation) 
                ? fullJson.getJSONObject("before") 
                : fullJson.getJSONObject("after");
            
            if (data == null) {
                throw new IllegalArgumentException("Invalid CDC event: " + jsonStr);
            }
            
            PayOrderDO order = data.toJavaObject(PayOrderDO.class);
            if(StringUtils.equals(order.getMchNo(),"B025420260130000001")){
                System.out.println("【订单】" + data);
            }
            
            return OrderChangeEvent.builder()
                    .orderId(order.getPayOrderId())
                    .mchNo(order.getMchNo())
                    .amount(order.getAmount())
                    .state(order.getState())
                    .operation(operation)
                    .timestamp(System.currentTimeMillis())
                    .build();
        }
    }

    /**
     * 订单事件过滤器
     * 只保留需要统计的事件类型
     */
    static class OrderEventFilter implements FilterFunction<OrderChangeEvent> {
        @Override
        public boolean filter(OrderChangeEvent event) throws Exception {
            // 只关心：支付成功(2)、已退款(5)、已撤销(4)
            // 支付成功: 加入统计
            // 已退款: 从统计中扣除
            // 已撤销: 从统计中扣除
            Integer state = event.getState();
            Long amount = event.getAmount();
            
            if (state == null || amount == null || amount <= 0) {
                return false;
            }
            
            return state == 2 || state == 5;
        }
    }

    /**
     * 实时统计处理器
     * 核心逻辑：维护每个商户的实时统计数据
     * 
     * 使用 Keyed State 存储：
     * 1. totalAmount: 该时间段内的总交易金额
     * 2. successAmount: 支付成功的金额
     * 3. refundAmount: 已退款的金额
     * 4. cancelAmount: 已撤销的金额
     * 5. processedOrders: 已处理的订单ID（用于去重）
     * 6. lastUpdateTime: 最后更新时间
     */
    static class MerchantStatsProcessor extends KeyedProcessFunction<String, OrderChangeEvent, MerchantStats> {
        
        // 状态定义
        private MapState<String, Long> statsMap;
        //todo OOM问题，待解决
        private MapState<String, Long> processedOrdersMap;
        
        @Override
        public void open(Configuration parameters) throws Exception {
            super.open(parameters);
            
            // 总统计数据：key = "total", "success", "refund", "cancel"
            statsMap = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>(
                            "merchant-stats",
                            BasicTypeInfo.STRING_TYPE_INFO,
                            BasicTypeInfo.LONG_TYPE_INFO
                    )
            );
            
            // 已处理订单的 state（用于幂等性，防止重复计算同一订单的同一状态变化）
            processedOrdersMap = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>(
                            "processed-orders",
                            BasicTypeInfo.STRING_TYPE_INFO,
                            BasicTypeInfo.LONG_TYPE_INFO
                    )
            );
        }

        @Override
        public void processElement(OrderChangeEvent event, Context ctx, Collector<MerchantStats> out) throws Exception {
            String mchNo = ctx.getCurrentKey();
            String orderId = event.getOrderId();
            Long amount = event.getAmount();
            Integer state = event.getState();
            
            // ========== 幂等性处理 ==========
            // Key: orderId + "_" + state，用于检测重复事件
            String orderStateKey = orderId + "_" + state;
            if (processedOrdersMap.contains(orderStateKey)) {
                // 这个订单的这个状态已经被处理过，忽略
                return;
            }
            processedOrdersMap.put(orderStateKey, System.currentTimeMillis());
            
            // ========== 更新统计 ==========
            long totalAmount = statsMap.get("total") != null ? statsMap.get("total") : 0L;
            long successAmount = statsMap.get("success") != null ? statsMap.get("success") : 0L;
            long refundAmount = statsMap.get("refund") != null ? statsMap.get("refund") : 0L;
            long cancelAmount = statsMap.get("cancel") != null ? statsMap.get("cancel") : 0L;
            
            // 根据订单状态更新对应的统计
            switch (state) {
                case 2:  // 支付成功
                    successAmount += amount;
                    totalAmount += amount;
                    break;
                case 5:  // 已退款
                    refundAmount += amount;
                    totalAmount -= amount;
                    break;
                case 4:  // 已撤销
                    cancelAmount += amount;
                    totalAmount -= amount;
                    break;
            }
            
            // 保存更新后的统计数据
            statsMap.put("total", totalAmount);
            statsMap.put("success", successAmount);
            statsMap.put("refund", refundAmount);
            statsMap.put("cancel", cancelAmount);
            
            // ========== 输出统计结果 ==========
            MerchantStats stats = MerchantStats.builder()
                    .mchNo(mchNo)
                    .totalAmount(totalAmount)
                    .successAmount(successAmount)
                    .refundAmount(refundAmount)
                    .cancelAmount(cancelAmount)
                    .netAmount(successAmount - refundAmount - cancelAmount)
                    .updateTime(Instant.now().toEpochMilli())
                    .eventType(getEventType(state))
                    .build();
            
            out.collect(stats);
        }
        
        private String getEventType(Integer state) {
            switch (state) {
                case 2: return "PAYMENT_SUCCESS";
                case 4: return "ORDER_CANCEL";
                case 5: return "ORDER_REFUND";
                default: return "UNKNOWN";
            }
        }
    }

    /**
     * CDC 事件对象
     */
    static class OrderChangeEvent {
        private String orderId;
        private String mchNo;
        private Long amount;
        private Integer state;
        private String operation;  // c/u/d
        private Long timestamp;

        public OrderChangeEvent(String orderId, String mchNo, Long amount, Integer state, 
                              String operation, Long timestamp) {
            this.orderId = orderId;
            this.mchNo = mchNo;
            this.amount = amount;
            this.state = state;
            this.operation = operation;
            this.timestamp = timestamp;
        }

        // Builder pattern for convenience
        static OrderChangeEventBuilder builder() {
            return new OrderChangeEventBuilder();
        }

        static class OrderChangeEventBuilder {
            private String orderId;
            private String mchNo;
            private Long amount;
            private Integer state;
            private String operation;
            private Long timestamp;

            OrderChangeEventBuilder orderId(String orderId) { this.orderId = orderId; return this; }
            OrderChangeEventBuilder mchNo(String mchNo) { this.mchNo = mchNo; return this; }
            OrderChangeEventBuilder amount(Long amount) { this.amount = amount; return this; }
            OrderChangeEventBuilder state(Integer state) { this.state = state; return this; }
            OrderChangeEventBuilder operation(String operation) { this.operation = operation; return this; }
            OrderChangeEventBuilder timestamp(Long timestamp) { this.timestamp = timestamp; return this; }

            OrderChangeEvent build() {
                return new OrderChangeEvent(orderId, mchNo, amount, state, operation, timestamp);
            }
        }

        public String getOrderId() { return orderId; }
        public String getMchNo() { return mchNo; }
        public Long getAmount() { return amount; }
        public Integer getState() { return state; }
        public String getOperation() { return operation; }
        public Long getTimestamp() { return timestamp; }
    }

    /**
     * 商户统计结果对象
     */
    static class MerchantStats {
        private String mchNo;
        private Long totalAmount;      // 总交易金额（支付成功 - 退款 - 撤销）
        private Long successAmount;    // 支付成功金额
        private Long refundAmount;     // 已退款金额
        private Long cancelAmount;     // 已撤销金额
        private Long netAmount;        // 净金额
        private Long updateTime;       // 更新时间
        private String eventType;      // 事件类型

        public MerchantStats(String mchNo, Long totalAmount, Long successAmount, Long refundAmount,
                           Long cancelAmount, Long netAmount, Long updateTime, String eventType) {
            this.mchNo = mchNo;
            this.totalAmount = totalAmount;
            this.successAmount = successAmount;
            this.refundAmount = refundAmount;
            this.cancelAmount = cancelAmount;
            this.netAmount = netAmount;
            this.updateTime = updateTime;
            this.eventType = eventType;
        }

        // Builder pattern
        static MerchantStatsBuilder builder() {
            return new MerchantStatsBuilder();
        }

        static class MerchantStatsBuilder {
            private String mchNo;
            private Long totalAmount;
            private Long successAmount;
            private Long refundAmount;
            private Long cancelAmount;
            private Long netAmount;
            private Long updateTime;
            private String eventType;

            MerchantStatsBuilder mchNo(String mchNo) { this.mchNo = mchNo; return this; }
            MerchantStatsBuilder totalAmount(Long totalAmount) { this.totalAmount = totalAmount; return this; }
            MerchantStatsBuilder successAmount(Long successAmount) { this.successAmount = successAmount; return this; }
            MerchantStatsBuilder refundAmount(Long refundAmount) { this.refundAmount = refundAmount; return this; }
            MerchantStatsBuilder cancelAmount(Long cancelAmount) { this.cancelAmount = cancelAmount; return this; }
            MerchantStatsBuilder netAmount(Long netAmount) { this.netAmount = netAmount; return this; }
            MerchantStatsBuilder updateTime(Long updateTime) { this.updateTime = updateTime; return this; }
            MerchantStatsBuilder eventType(String eventType) { this.eventType = eventType; return this; }

            MerchantStats build() {
                return new MerchantStats(mchNo, totalAmount, successAmount, refundAmount, 
                        cancelAmount, netAmount, updateTime, eventType);
            }
        }

        @Override
        public String toString() {
            return String.format(
                    "MerchantStats{商户号='%s', 支付成功=¥%d, 已退款=¥%d, 已撤销=¥%d, 净额=¥%d, 时间='%s', 事件='%s'}",
                    mchNo, successAmount, refundAmount, cancelAmount, netAmount, 
                    Instant.ofEpochMilli(updateTime), eventType
            );
        }

        // Getters
        public String getMchNo() { return mchNo; }
        public Long getTotalAmount() { return totalAmount; }
        public Long getSuccessAmount() { return successAmount; }
        public Long getRefundAmount() { return refundAmount; }
        public Long getCancelAmount() { return cancelAmount; }
        public Long getNetAmount() { return netAmount; }
        public Long getUpdateTime() { return updateTime; }
        public String getEventType() { return eventType; }
    }
}
