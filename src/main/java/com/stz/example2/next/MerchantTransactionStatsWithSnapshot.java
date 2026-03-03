package com.stz.example2.next;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.stz.PayOrderDO;
import com.ververica.cdc.connectors.mysql.source.MySqlSource;
import com.ververica.cdc.connectors.mysql.table.StartupOptions;
import com.ververica.cdc.debezium.JsonDebeziumDeserializationSchema;
import lombok.Data;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.configuration.WebOptions;
import org.apache.flink.runtime.state.filesystem.FsStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Instant;

/**
 * 实时商户交易统计系统 - 正确的快照 + 增量方案
 * 
 * 核心思想：
 * 1. 初始化快照阶段：读取当前数据库中的统计数据（支付成功、退款等累积值）
 * 2. 增量更新阶段：处理 Binlog 增量变化（新的支付、退款事件）
 * 3. 两套逻辑分离：快照数据直接覆盖 State，增量数据累加/累减
 * 
 * 数据流：
 * ┌─────────────────────────────────────────────┐
 * │  MySQL 数据库中的订单表 (t_pay_order)        │
 * │  包含所有订单的当前状态（完整历史）          │
 * └──────────────┬──────────────────────────────┘
 *                │
 *   ┌────────────┴─────────────┐
 *   │                          │
 *   ▼ (第一阶段)               ▼ (第二阶段)
 * 初始化快照                 Binlog 增量
 * ┌──────────────┐           ┌─────────────┐
 * │ SELECT * 统计 │           │ CDC 增量事件 │
 * │ GROUP BY mch │           │ (支付/退款) │
 * └──────┬───────┘           └────────┬────┘
 *        │                            │
 *        └────────────┬───────────────┘
 *                     ▼
 *          ┌──────────────────────┐
 *          │  KeyedProcessFunction │
 *          │  (两套不同的处理逻辑) │
 *          └──────────┬───────────┘
 *                     │
 *          ┌──────────┴──────────┐
 *          │                     │
 *    快照数据：直接覆盖      增量数据：累加/累减
 *    state.put(mchNo,      state.update(mchNo,
 *              snapshot)           delta)
 *          │                     │
 *          └──────────┬──────────┘
 *                     ▼
 *          ┌──────────────────────┐
 *          │  实时统计结果        │
 *          │  (准确的累积数据)    │
 *          └──────────────────────┘
 */
public class MerchantTransactionStatsWithSnapshot {

    public static void main(String[] args) throws Exception {
        
        Configuration conf = new Configuration();
        conf.setBoolean(WebOptions.SUBMIT_ENABLE, true);
        conf.setInteger(RestOptions.PORT, 8082);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironmentWithWebUI(conf);

        env.enableCheckpointing(5000);
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
        env.setStateBackend(new FsStateBackend("file:///tmp/flink-state", true));

        MySqlSource<String> mySqlSource = MySqlSource.<String>builder()
                .hostname("8.140.55.76")
                .port(3306)
                .databaseList("hy_unipay")
                .tableList("hy_unipay.t_pay_order")
                .username("canal")
                .password("Canal@123456")
                .serverTimeZone("Asia/Shanghai")
                .deserializer(new JsonDebeziumDeserializationSchema())
                // ========== 关键：使用 INITIAL 启动模式 ==========
                // 这意味着：
                // 1. 第一次启动时，会读取表的全量快照（SELECT * FROM t_pay_order）
                // 2. 读取完快照后，自动切换到 Binlog 增量模式
                // 3. Checkpoint 中会记录切换点，故障恢复时从该点继续
                .startupOptions(StartupOptions.initial())
                .build();

        // ========== 第一步：解析 CDC 事件 ==========
        DataStream<CdcChangeEvent> rawEvents = env.fromSource(
                mySqlSource,
                WatermarkStrategy.noWatermarks(),
                "MySQL-CDC-Source"
        )
        .setParallelism(1)
        .map(new CdcEventMapper());

        // ========== 第二步：分离两种事件 ==========
        // 关键：需要区分这是快照数据还是增量数据
        SingleOutputStreamOperator<CdcChangeEvent> categorizedEvents = rawEvents
                .map(new EventCategorizer());

        // ========== 第三步：使用双套逻辑处理 ==========
        SingleOutputStreamOperator<MerchantStats> merchantStats = categorizedEvents
                .keyBy(event -> event.getMchNo())
                .process(new MerchantStatsProcessorWithSnapshot());

        merchantStats.print("【实时商户统计】");

        env.execute("实时商户交易统计系统（带快照）");
    }

    /**
     * CDC 变化事件
     */
    static class CdcChangeEvent {
        private String orderId;
        private String mchNo;
        private Long amount;
        private Integer state;  // 订单状态
        private String operation;  // c/u/d
        private Long timestamp;
        private boolean isSnapshot;  // 关键：标记是否来自快照
        
        // Constructor & Getters
        public CdcChangeEvent(String orderId, String mchNo, Long amount, Integer state,
                            String operation, Long timestamp, boolean isSnapshot) {
            this.orderId = orderId;
            this.mchNo = mchNo;
            this.amount = amount;
            this.state = state;
            this.operation = operation;
            this.timestamp = timestamp;
            this.isSnapshot = isSnapshot;
        }

        public String getOrderId() { return orderId; }
        public String getMchNo() { return mchNo; }
        public Long getAmount() { return amount; }
        public Integer getState() { return state; }
        public String getOperation() { return operation; }
        public Long getTimestamp() { return timestamp; }
        public boolean isSnapshot() { return isSnapshot; }
    }

    /**
     * ========== 第一步：解析 CDC JSON ==========
     * 将原始 JSON 转换为内部的 CdcChangeEvent 对象
     */
    static class CdcEventMapper implements MapFunction<String, CdcChangeEvent> {
        @Override
        public CdcChangeEvent map(String jsonStr) throws Exception {
            JSONObject fullJson = JSON.parseObject(jsonStr);
            String operation = fullJson.getString("op");  // c/u/d
            
            // 获取数据：快照是 INSERT，增量可能是 INSERT/UPDATE/DELETE
            JSONObject data = "d".equals(operation)
                    ? fullJson.getJSONObject("before")
                    : fullJson.getJSONObject("after");
            
            if (data == null) {
                throw new IllegalArgumentException("Invalid CDC event: " + jsonStr);
            }
            
            PayOrderDO order = data.toJavaObject(PayOrderDO.class);
            
            // ========== 关键：如何判断是快照还是增量？ ==========
            // 方法 1：使用 source.snapshot 字段（Debezium 提供）
            JSONObject source = fullJson.getJSONObject("source");
            boolean isSnapshot = source != null && source.getBoolean("snapshot");
            
            return new CdcChangeEvent(
                    order.getPayOrderId(),
                    order.getMchNo(),
                    order.getAmount(),
                    order.getState(),
                    operation,
                    System.currentTimeMillis(),
                    isSnapshot
            );
        }
    }

    /**
     * ========== 第二步：事件分类 ==========
     * 快照事件和增量事件需要不同的处理方式
     * 这里可以进一步分类或标记
     */
    static class EventCategorizer implements MapFunction<CdcChangeEvent, CdcChangeEvent> {
        @Override
        public CdcChangeEvent map(CdcChangeEvent event) throws Exception {
            // 可以在这里做进一步的分类或验证
            // 比如：快照阶段过滤出有效的订单（state=2,4,5）等
            return event;
        }
    }

    /**
     * ========== 第三步：处理器（两套逻辑） ==========
     * 
     * 快照数据处理流程：
     * ┌─────────────────────────────────────────┐
     * │ 快照数据：来自 SELECT * 的全量数据       │
     * │ 特点：包含所有订单的当前完整状态         │
     * │ 操作：直接更新 State 中的统计数据        │
     * └────────────────┬────────────────────────┘
     *                  │
     *         例：商户 A 有以下订单：
     *         - order1: state=2, amount=100 (支付成功)
     *         - order2: state=5, amount=30  (已退款)
     *         - order3: state=2, amount=50  (支付成功)
     *                  │
     *                  ▼
     *         快照统计：支付成功=150, 已退款=30, 净额=120
     *                  │
     *    ┌─────────────┴──────────────┐
     *    │                            │
     *    ▼                            ▼
     * state.put("success", 150)   state.put("refund", 30)
     *    │                            │
     *    └─────────────┬──────────────┘
     *                  ▼
     *        State 被初始化为快照值
     * 
     * 增量数据处理流程：
     * ┌─────────────────────────────────────────┐
     * │ 增量数据：来自 Binlog 的变化事件         │
     * │ 特点：某个订单的状态从 2→5（成功→退款）  │
     * │ 操作：累加/累减到已有的 State 中         │
     * └────────────────┬────────────────────────┘
     *                  │
     *         例：订单 order1 的状态变为退款
     *         operation=UPDATE, state=5, amount=100
     *                  │
     *                  ▼
     *         需要理解：这条订单的"变化"是什么？
     *         - 之前：支付成功（state=2）
     *         - 现在：已退款（state=5）
     *         - 变化：支付成功金额 -= 100, 退款金额 += 100
     *                  │
     *    ┌─────────────┴──────────────┐
     *    │                            │
     *    ▼                            ▼
     * state.update("success",    state.update("refund",
     *         150-100=50)                30+100=130)
     *    │                            │
     *    └─────────────┬──────────────┘
     *                  ▼
     *    State 根据增量变化更新
     *    支付成功=50, 已退款=130, 净额=-80（异常）
     *
     * ========== 关键问题 ==========
     * Q: 如何知道订单之前的状态是什么？
     * A: 这是增量处理的难点！Binlog 只告诉我们当前状态，
     *    不告诉我们之前的状态。
     * 
     * 解决方案：
     * 方案 A：保存每个订单的上一个状态（processedOrders）
     *        ↓
     *        比较 before 和 after 的 state 差异
     *        ↓
     *        计算需要增减的金额
     *
     * 方案 B：只处理特定的状态转移（推荐）
     *        ↓
     *        只关心："支付成功 state=2" 和 "已退款/撤销 state=5,4"
     *        ↓
     *        当看到 state=2 时：金额 +=(来自 after)
     *        当看到 state=5 时：金额 -=(来自 after)
     *        ↓
     *        假设每条订单最多发生一次状态转移
     *        （实际可能转移多次，需要用 before/after 比对）
     */
    static class MerchantStatsProcessorWithSnapshot extends KeyedProcessFunction<String, CdcChangeEvent, MerchantStats> {
        
        // ========== State 定义 ==========
        // 存储商户的统计数据
        private MapState<String, Long> statsMap;
        
        // 存储每个订单当前的状态（用于计算增量）
        private MapState<String, OrderStateSnapshot> orderStateMap;
        
        // ========== 流程标记 ==========
        // 记录快照阶段是否已完成
        // 用于区分何时停止接收快照，开始处理增量
        private transient boolean snapshotInitialized = false;
        
        @Override
        public void open(Configuration parameters) throws Exception {
            super.open(parameters);
            
            // 初始化统计数据 State
            statsMap = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>(
                            "merchant-stats",
                            BasicTypeInfo.STRING_TYPE_INFO,
                            BasicTypeInfo.LONG_TYPE_INFO
                    )
            );
            
            // 初始化订单状态快照 State（用于追踪每个订单）
            orderStateMap = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>(
                            "order-state-snapshot",
                            BasicTypeInfo.STRING_TYPE_INFO,
                            org.apache.flink.api.java.typeutils.TypeExtractor.createTypeInfo(OrderStateSnapshot.class)
                    ) {{
                        // 注意：需要序列化 OrderStateSnapshot
                        // 这里简化，实际应该使用 Kryo 序列化
                    }}
            );
        }

        @Override
        public void processElement(CdcChangeEvent event, Context ctx, Collector<MerchantStats> out) throws Exception {
            String mchNo = ctx.getCurrentKey();
            String orderId = event.getOrderId();
            Integer newState = event.getState();
            Long amount = event.getAmount();
            
            // ========== 第一阶段：处理快照数据 ==========
            if (event.isSnapshot()) {
                // 这是初始化快照，不是增量更新
                // 我们需要统计当前所有订单的汇总
                // 但问题是：我们收到的是一条一条的订单，而不是汇总结果
                // 
                // 解决：使用 CDC 的 snapshot 完成标记来确定何时快照结束
                // 当接收到 snapshot=false 的第一条事件时，说明快照已完成
                
                // 对于快照中的每条订单，根据其状态更新统计
                processSnapshotOrder(mchNo, orderId, newState, amount, out);
                return;
            }
            
            // ========== 第二阶段：处理增量数据 ==========
            processIncrementalOrder(mchNo, orderId, newState, amount, out);
        }
        
        /**
         * 处理快照数据（初始化阶段）
         * 
         * 快照包含：所有当前状态的订单（支付成功、已退款、已撤销等）
         * 逻辑：直接累加统计
         * 
         * 注意：快照可能包含多种状态的订单，需要根据 state 分类统计
         */
        private void processSnapshotOrder(String mchNo, String orderId, Integer state, 
                                         Long amount, Collector<MerchantStats> out) throws Exception {
            
            // 保存订单当前状态（用于之后的增量计算）
            orderStateMap.put(orderId, new OrderStateSnapshot(state, amount, System.currentTimeMillis()));
            
            // 根据订单状态进行快照统计
            long successAmount = statsMap.get("success") != null ? statsMap.get("success") : 0L;
            long refundAmount = statsMap.get("refund") != null ? statsMap.get("refund") : 0L;
            long cancelAmount = statsMap.get("cancel") != null ? statsMap.get("cancel") : 0L;
            
            // ========== 关键：快照中订单的处理 ==========
            // 快照中的订单已经经历过各种状态转移，我们只关心其当前状态
            // 如果订单当前状态是 2（支付成功），说明这笔钱已经进账了
            // 如果订单当前状态是 5（已退款），说明这笔钱已经退出去了
            // 我们的快照统计应该反映当前的累积状态
            
            switch (state) {
                case 2:  // 支付成功
                    // 快照中出现支付成功的订单，说明这笔钱在账户里
                    successAmount += amount;
                    break;
                case 5:  // 已退款
                    // 快照中出现已退款的订单，说明这笔钱已经退出去了
                    refundAmount += amount;
                    break;
                case 4:  // 已撤销
                    cancelAmount += amount;
                    break;
                // case 0,1,3,6: 忽略不相关的状态
            }
            
            // 保存更新后的统计
            statsMap.put("success", successAmount);
            statsMap.put("refund", refundAmount);
            statsMap.put("cancel", cancelAmount);
            
            // 输出当前统计（快照阶段会持续输出，直到快照完成）
            outputStats(mchNo, successAmount, refundAmount, cancelAmount, out, "SNAPSHOT");
        }
        
        /**
         * 处理增量数据（更新阶段）
         * 
         * 增量数据来自 Binlog，表示某个订单的状态发生了变化
         * 逻辑：需要计算这个变化对统计的影响，然后更新
         * 
         * 关键难点：
         * - Binlog 只告诉我们新状态，不直接告诉我们旧状态
         * - 需要从 before 和 after 中推断变化
         * 或者保存每个订单的上一个状态进行比较
         */
        private void processIncrementalOrder(String mchNo, String orderId, Integer newState,
                                           Long amount, Collector<MerchantStats> out) throws Exception {
            
            // 获取订单之前的状态
            OrderStateSnapshot oldSnapshot = orderStateMap.get(orderId);
            Integer oldState = oldSnapshot != null ? oldSnapshot.getState() : null;
            
            // ========== 情况 1：新订单（之前没有记录） ==========
            if (oldState == null) {
                // 这是一个新订单
                if (newState == 2) {
                    // 支付成功：新增金额
                    updateStats(mchNo, "success", amount, out, "NEW_PAYMENT");
                }
                // 其他状态（1,3 等中间状态）忽略
                // 因为最终会以最终状态的更新再来一次
                
                // 保存订单当前状态
                orderStateMap.put(orderId, new OrderStateSnapshot(newState, amount, System.currentTimeMillis()));
                return;
            }
            
            // ========== 情况 2：订单状态转移 ==========
            // 例：订单从支付成功 (2) 转换为已退款 (5)
            
            // 撤销之前的影响
            switch (oldState) {
                case 2:
                    updateStats(mchNo, "success", -oldSnapshot.getAmount(), out, "CANCEL_PAYMENT");
                    break;
                case 5:
                    updateStats(mchNo, "refund", -oldSnapshot.getAmount(), out, "CANCEL_REFUND");
                    break;
                case 4:
                    updateStats(mchNo, "cancel", -oldSnapshot.getAmount(), out, "CANCEL_CANCEL");
                    break;
            }
            
            // 添加新的影响
            switch (newState) {
                case 2:
                    updateStats(mchNo, "success", amount, out, "NEW_PAYMENT");
                    break;
                case 5:
                    updateStats(mchNo, "refund", amount, out, "NEW_REFUND");
                    break;
                case 4:
                    updateStats(mchNo, "cancel", amount, out, "NEW_CANCEL");
                    break;
            }
            
            // 更新订单的当前状态
            orderStateMap.put(orderId, new OrderStateSnapshot(newState, amount, System.currentTimeMillis()));
        }
        
        /**
         * 更新统计数据
         */
        private void updateStats(String mchNo, String statType, Long delta, 
                               Collector<MerchantStats> out, String eventType) throws Exception {
            long currentValue = statsMap.get(statType) != null ? statsMap.get(statType) : 0L;
            long newValue = currentValue + delta;
            statsMap.put(statType, newValue);
            
            // 获取最新的所有统计
            long successAmount = statsMap.get("success") != null ? statsMap.get("success") : 0L;
            long refundAmount = statsMap.get("refund") != null ? statsMap.get("refund") : 0L;
            long cancelAmount = statsMap.get("cancel") != null ? statsMap.get("cancel") : 0L;
            
            outputStats(mchNo, successAmount, refundAmount, cancelAmount, out, eventType);
        }
        
        /**
         * 输出统计结果
         */
        private void outputStats(String mchNo, long successAmount, long refundAmount, 
                               long cancelAmount, Collector<MerchantStats> out, String eventType) {
            long netAmount = successAmount - refundAmount - cancelAmount;
            
            MerchantStats stats = new MerchantStats(
                    mchNo,
                    successAmount + refundAmount + cancelAmount,  // totalAmount
                    successAmount,
                    refundAmount,
                    cancelAmount,
                    netAmount,
                    System.currentTimeMillis(),
                    eventType
            );
            
            out.collect(stats);
        }
    }

    /**
     * 订单状态快照（用于跟踪每个订单的当前状态）
     */
    static class OrderStateSnapshot {
        private Integer state;
        private Long amount;
        private Long timestamp;

        public OrderStateSnapshot() {
        }
        public OrderStateSnapshot(Integer state, Long amount, Long timestamp) {
            this.state = state;
            this.amount = amount;
            this.timestamp = timestamp;
        }

        public Integer getState() {
            return state;
        }

        public void setState(Integer state) {
            this.state = state;
        }

        public Long getAmount() {
            return amount;
        }

        public void setAmount(Long amount) {
            this.amount = amount;
        }

        public Long getTimestamp() {
            return timestamp;
        }

        public void setTimestamp(Long timestamp) {
            this.timestamp = timestamp;
        }
    }

    /**
     * 商户统计结果
     */
    static class MerchantStats {
        private String mchNo;
        private Long totalAmount;
        private Long successAmount;
        private Long refundAmount;
        private Long cancelAmount;
        private Long netAmount;
        private Long updateTime;
        private String eventType;
        
        public MerchantStats(String mchNo, Long totalAmount, Long successAmount,
                           Long refundAmount, Long cancelAmount, Long netAmount,
                           Long updateTime, String eventType) {
            this.mchNo = mchNo;
            this.totalAmount = totalAmount;
            this.successAmount = successAmount;
            this.refundAmount = refundAmount;
            this.cancelAmount = cancelAmount;
            this.netAmount = netAmount;
            this.updateTime = updateTime;
            this.eventType = eventType;
        }
        
        @Override
        public String toString() {
            return String.format(
                    "MerchantStats{商户号='%s', 支付成功=¥%d, 已退款=¥%d, 已撤销=¥%d, 净额=¥%d, 事件='%s', 时间='%s'}",
                    mchNo, successAmount, refundAmount, cancelAmount, netAmount,
                    eventType, Instant.ofEpochMilli(updateTime)
            );
        }
    }
}
