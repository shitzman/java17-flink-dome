# processedOrdersMap 防 OOM 优化方案详解

## 🔴 问题诊断

### 为什么会 OOM？

```
原始方案中的 processedOrdersMap 无限增长：

Day 1:  1000W 订单 → 存储 1000W 去重记录 (500MB)
Day 2:  2000W 订单 → 存储 2000W 去重记录 (1GB)
Day 3:  3000W 订单 → 存储 3000W 去重记录 (1.5GB)
...
Day 7:  7000W 订单 → 存储 7000W 去重记录 (3.5GB) ❌ OOM！

内存占用：
- 每条记录：orderId + "_" + state + timestamp ≈ 50 字节
- 1000W 订单/天：50 字节 × 1000W = 500MB/天
- 7 天累积：3.5GB（典型服务器堆内存超限）
```

### 症状

```
java.lang.OutOfMemoryError: Java heap space
或
java.lang.OutOfMemoryError: GC overhead limit exceeded

表现：
- 任务突然崩溃
- 内存占用持续上升
- Checkpoint 变慢
- GC 频繁且长时间暂停
```

---

## ✅ 5 个优化方案对比

### 方案 1️⃣：时间窗口清理（⭐⭐⭐⭐⭐ 推荐）

**核心思想**
```java
cleanupExpiredRecords(currentTime);  // 删除 7 天前的记录
```

**内存占用** 
```
只保留最近 7 天的数据
1000W/天 × 7 天 = 7000W 条 × 50 字节 = 3.5GB
→ 稳定在 3.5GB（不再增长）✅
```

**优点**
- ✅ 最简单，代码改动少
- ✅ 内存占用可控且稳定
- ✅ 完全的去重准确率
- ✅ 适合大多数场景

**缺点**
- ⚠️ 清理扫描有性能开销（~10ms 扫描 7000W 条记录）
- ⚠️ 超过 7 天的重复订单无法去重（但实际很少发生）

**何时使用**
```
✅ 日均订单 <5000W（内存占用 <2.5GB）
✅ 可以接受 7 天的去重窗口
✅ 追求简单和稳定性
```

**实现代码**
```java
private static final long RETENTION_DAYS = 7;

private void cleanupExpiredRecords(long currentTime) throws Exception {
    long threshold = currentTime - (RETENTION_DAYS * 24 * 3600 * 1000);
    
    for (Iterator<Map.Entry<String, Long>> iter = processedOrdersMap.iterator(); 
         iter.hasNext(); ) {
        Map.Entry<String, Long> entry = iter.next();
        if (entry.getValue() < threshold) {
            iter.remove();  // 删除过期
        }
    }
}
```

---

### 方案 2️⃣：布隆过滤器（⭐⭐⭐⭐ 内存极小）

**核心思想**
```
用位数组替代 HashMap，极端压缩内存
```

**内存占用对比**
```
HashMap：   1000W 记录 × 50 字节 = 500MB/天
           7 天 = 3.5GB（增长到爆）

布隆过滤器：1000W 元素 × 1.2 bit = 1.2MB
           7 天 = 8.4MB（节省 416 倍！）
```

**优点**
- ✅ 内存占用极小（1.2MB vs 500MB）
- ✅ 完全不受数据量影响
- ✅ 查询速度快（O(k)，k 为哈希函数个数）

**缺点**
- ❌ 存在假阳性（0.01% 误判率）
  - 误判导致重复订单被当作已处理，实际不重复
  - 影响：很少有真正的 7 天后重复，所以影响很小
- ❌ 无法删除元素（只能清空整个过滤器）

**何时使用**
```
✅ 超大流量（日均 >5000W 订单）
✅ 内存极度紧张（<100MB 可用）
✅ 可以接受 0.01% 的误判率
```

**内存计算**
```
假设要过滤 1000W 元素，误判率 0.01%：
m = -n * ln(p) / ln(2)²
m = -10000000 * ln(0.0001) / 0.481 
m ≈ 96 Mb = 12 MB

比 HashMap 的 500MB 节省 41 倍！
```

---

### 方案 3️⃣：多层缓存（⭐⭐⭐⭐⭐ 最优选择）

**核心思想**
```
        热数据缓存
        (内存 Map)
        1 小时
        ↓
      温数据缓存
      (MapState)
      7 天
      ↓
    冷数据清理
    (定期删除)
```

**内存占用**
```
热缓存（最近 1 小时）：
- 1000W/天 ÷ 24 小时 = 41.6W/小时
- 41.6W × 50 字节 = 20MB

温缓存（最近 7 天）：
- 持久化到 RocksDB（磁盘）
- 或内存 100MB（可配置）

总计：120MB（相比 3.5GB 节省 96%）✅
```

**优点**
- ✅ 内存占用极小（<150MB）
- ✅ 性能最优（热数据秒级，温数据毫秒级）
- ✅ 100% 准确率（无误判）
- ✅ 可靠性高（温数据持久化）

**缺点**
- ⚠️ 实现相对复杂
- ⚠️ 需要管理两层缓存的生命周期

**何时使用**
```
✅ 生产环境首选
✅ 日均 100W-5000W 订单
✅ 追求性能和准确性的完美平衡
```

**实现概览**
```java
// 热缓存：内存 ConcurrentHashMap
private transient Map<String, Long> hotCache;

// 温缓存：Flink MapState（可溢出到磁盘）
private MapState<String, Long> warmCache;

// 处理逻辑：
1. 查询 hotCache → 秒级(<1ms)
2. 如果未中，查询 warmCache → 毫秒级(<10ms)
3. 如果都未中，新增到两层都添加
4. 定期清理两层的过期数据
```

---

### 方案 4️⃣：外部存储 Redis（⭐⭐⭐⭐ 分布式）

**核心思想**
```
Flink → Redis（查询）→ 返回
       (网络 IO)

优点：Flink 内存占用 = 0
```

**性能对比**
```
本地查询：<1ms（方案 1-3）
Redis 查询：1-10ms（方案 4）
性能差异：10 倍

但仍可接受，因为：
- 网络延迟 ~1ms
- Redis 查询 ~0.1ms
- 总计 ~2ms
```

**优点**
- ✅ Flink 内存占用接近 0（只保留少量缓存）
- ✅ 可跨多个 Flink 实例共享去重状态
- ✅ Redis 自动 TTL 清理
- ✅ 分布式架构，易于扩展

**缺点**
- ❌ 网络开销（每条消息一次网络往返）
- ❌ 依赖外部服务（Redis 宕机 = 去重失败）
- ❌ 增加运维复杂度

**何时使用**
```
✅ 多个 Flink 实例需要共享状态
✅ 已有 Redis 集群
✅ 可以接受网络延迟
✅ 超大流量（日均 >5000W）
```

**实现概览**
```java
// 每条消息都访问 Redis
try (Jedis jedis = jedisPool.getResource()) {
    if (jedis.exists("processed:" + orderStateKey)) {
        return;  // 已处理
    }
    jedis.setex("processed:" + orderStateKey, 7*24*3600, "1");
}
```

**Redis 配置建议**
```bash
# Redis 内存配置
maxmemory: 2GB
maxmemory-policy: allkeys-lru  # 内存满时自动删除最少使用的 key

# 持久化（可选，用于恢复）
save ""  # 禁用 RDB（我们不需要持久化）
appendonly no
```

---

### 方案 5️⃣：概率性清理（⭐⭐⭐ 均衡方案）

**核心思想**
```
不是定期清理所有，而是随机抽样清理
避免突然的大扫描导致性能抖动
```

**性能特性**
```
定期清理（方案 1）：
Checkpoint 周期 → [扫描 7000W] → ~50ms 抖动

概率清理（方案 5）：
每条消息 → 0.1% 概率 [扫描 7000W/1000] → ~0.05ms 平均

优势：清理开销均匀分布 ✅
```

**优点**
- ✅ 延迟分布均匀，无突发抖动
- ✅ 实现简单
- ✅ 适合对延迟敏感的场景

**缺点**
- ⚠️ 清理不规律，难以预测
- ⚠️ 极端情况下可能积累过多数据

**何时使用**
```
✅ 对延迟极度敏感
✅ 可以容忍清理的随机性
✅ 日均 <1000W 订单
```

**实现概览**
```java
private static final double CLEANUP_PROBABILITY = 0.001;  // 0.1%

@Override
public void processElement(OrderChangeEvent event, Context ctx, Collector<MerchantStats> out) {
    // 以 0.1% 概率触发清理
    if (Math.random() < CLEANUP_PROBABILITY) {
        cleanupExpiredRecords(System.currentTimeMillis());
    }
    
    // 正常去重逻辑...
}
```

---

## 📊 完整对比矩阵

| 指标 | 方案1 | 方案2 | 方案3 | 方案4 | 方案5 |
|------|------|------|------|------|------|
| **内存占用** | 3.5GB | 1.2MB | 100MB | 0MB | 3.5GB |
| **准确率** | 100% | 99.99% | 100% | 100% | 100% |
| **查询速度** | <1ms | <1ms | <1ms | 2-10ms | <1ms |
| **实现复杂度** | 低 | 中 | 高 | 中 | 低 |
| **可靠性** | 高 | 高 | 高 | 中 | 高 |
| **运维成本** | 低 | 低 | 中 | 高 | 低 |
| **适用流量** | <1000W | >1000W | 100W-5000W | >5000W | <1000W |
| **性能稳定性** | ⚠️ 有抖动 | ✅ 稳定 | ✅ 稳定 | ✅ 稳定 | ✅ 稳定 |

---

## 🎯 流量规模推荐

```
日均订单量    | 推荐方案              | 原因
-------------|---------------------|----------
<100W        | 方案 1 原始方案       | 内存占用 <50MB
             | 或 方案 1             | 
100W-500W    | 方案 1 + 时间窗口     | 内存占用 <250MB
500W-1000W   | 方案 3 多层缓存       | 内存占用 <100MB
1000W-5000W  | 方案 3 多层缓存       | 推荐方案
5000W+       | 方案 4 Redis          | 或 方案 2 布隆
             | 或 方案 2 布隆         |
10000W+      | 方案 4 Redis + 集群   | 分布式架构
```

---

## 💡 生产环境最佳实践

### 🥇 首选方案：多层缓存 + 定期清理

```java
// 在 MerchantStatsProcessor 中实现

// 1. 热缓存（内存）
private transient ConcurrentHashMap<String, Long> hotCache;

// 2. 温缓存（MapState，可持久化）
private MapState<String, Long> warmCache;

@Override
public void processElement(OrderChangeEvent event, Context ctx, Collector<MerchantStats> out) {
    String orderStateKey = event.getOrderId() + "_" + event.getState();
    long now = System.currentTimeMillis();
    
    // Step 1: 检查热缓存（最快）
    if (hotCache.containsKey(orderStateKey)) {
        return;  // 已处理
    }
    
    // Step 2: 检查温缓存（次快）
    if (warmCache.contains(orderStateKey)) {
        hotCache.put(orderStateKey, now);  // 晋升到热缓存
        return;
    }
    
    // Step 3: 新事件，两层都记录
    hotCache.put(orderStateKey, now);
    warmCache.put(orderStateKey, now);
    
    // Step 4: 清理过期数据（定期）
    cleanupHotCache(now);
    cleanupWarmCache(now);
    
    // 处理业务逻辑...
    processOrderEvent(event, ctx, out);
}

private void cleanupHotCache(long now) {
    // 删除 1 小时前的数据
    long threshold = now - 3600000;
    hotCache.entrySet().removeIf(e -> e.getValue() < threshold);
}

private void cleanupWarmCache(long now) throws Exception {
    // 删除 7 天前的数据
    long threshold = now - (7 * 24 * 3600000L);
    for (Iterator<Map.Entry<String, Long>> iter = warmCache.iterator(); iter.hasNext(); ) {
        if (iter.next().getValue() < threshold) {
            iter.remove();
        }
    }
}
```

### 📊 添加监控指标

```java
// 在 Flink metrics 中添加自定义指标

@Override
public void open(Configuration parameters) throws Exception {
    super.open(parameters);
    
    // 监控热缓存大小
    getRuntimeContext().getMetricGroup()
            .gauge("hot_cache_size", hotCache::size);
    
    // 监控温缓存大小
    getRuntimeContext().getMetricGroup()
            .gauge("warm_cache_size", () -> {
                int count = 0;
                for (@SuppressWarnings("unused") var entry : warmCache.entries()) {
                    count++;
                }
                return count;
            });
}
```

### 🚨 告警规则

```
# Prometheus 告警规则

- alert: HighProcessedOrdersMapSize
  expr: processed_orders_map_size > 100000000  # >1 亿
  for: 5m
  annotations:
    summary: "processedOrdersMap 过大，可能 OOM"
    action: "检查清理逻辑是否生效"

- alert: HighMemoryUsage
  expr: jvm_memory_used_bytes / jvm_memory_max_bytes > 0.85
  for: 5m
  annotations:
    summary: "JVM 内存占用超过 85%"
    action: "紧急扩容或优化内存"
```

---

## 🔧 如何选择？

**回答这 3 个问题，确定最优方案：**

### Q1：日均订单量是多少？
```
< 500W   → 方案 1（简单足够）
500W-2000W → 方案 3（最优）
> 2000W  → 方案 4 或 方案 2
```

### Q2：服务器内存有多少？
```
< 2GB    → 方案 2 或 方案 4
2-8GB    → 方案 3（推荐）
> 8GB    → 方案 1 或方案 3
```

### Q3：能否接受误判？
```
必须 100% 准确 → 方案 1、3、4
可以 0.01% 误判 → 方案 2（内存最小）
```

---

## 📚 扩展阅读

- [Flink State 最佳实践](https://nightlies.apache.org/flink/flink-docs-release-1.15/docs/dev/datastream/state/state_backends/)
- [RocksDB 性能优化](https://github.com/facebook/rocksdb/wiki/Performance-Tuning)
- [布隆过滤器原理](https://en.wikipedia.org/wiki/Bloom_filter)
- [Redis 内存管理](https://redis.io/docs/management/memory-management/)

---

**总结：推荐在生产环境中使用 方案 3（多层缓存），它在性能、内存占用、准确率之间达到了完美平衡。**
