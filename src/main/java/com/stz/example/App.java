package com.stz.example;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.stz.PayOrderDO;
import com.ververica.cdc.connectors.mysql.source.MySqlSource;
import com.ververica.cdc.connectors.mysql.table.StartupOptions;
import com.ververica.cdc.debezium.JsonDebeziumDeserializationSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.configuration.WebOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
/**
 * Hello world!
 *
 */
public class App
{
    public static void main( String[] args ) throws Exception {

        Configuration conf = new Configuration();
        // 显式允许本地 WebUI
        conf.setBoolean(WebOptions.SUBMIT_ENABLE, true);
        conf.setInteger(RestOptions.PORT, 8082);
        //本地ui运行
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironmentWithWebUI(conf);

        //StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 关键：CDC 必须开启 Checkpoint
        env.enableCheckpointing(10000);

        MySqlSource<String> mySqlSource = MySqlSource.<String>builder()
                .hostname("8.140.55.76")        // 数据库地址
                .port(3306)                   // 端口
                .databaseList("hy_unipay")   // 监听的数据库名
                .tableList("hy_unipay.t_pay_order") // 监听的表名 (必须带库名: db.table)
                .username("canal")             // 用户名
                .password("Canal@123456")           // 密码 (请修改为你自己的密码)
                .serverTimeZone("Asia/Shanghai")
                .deserializer(new JsonDebeziumDeserializationSchema())
                /**
                 * 启动模式配置 (StartupOptions):
                 * - initial(): 第一次启动时读取全量数据，然后切换到 Binlog 读取增量 (最常用)
                 * - latest(): 只读取程序启动之后的 Binlog
                 * - timestamp(): 从指定时间戳开始读
                 */
                .startupOptions(StartupOptions.initial())
                .build();

        env.fromSource(mySqlSource, WatermarkStrategy.noWatermarks(), "MySQL-CDC")
                //并行度为1 单线程处理数据。
                .setParallelism(1)
                .map(jsonStr -> {
                    // 解析原始数据

                    JSONObject fullJson = JSON.parseObject(jsonStr);
                    String op = fullJson.getString("op");
                    System.out.println("jsonStr("+op+"):"+jsonStr);
                    // CDC 数据结构中，真正的字段在 "after" (增改) 或 "before" (删) 节点下
                    JSONObject data = fullJson.getJSONObject("after");
                    if ("d".equals(op)) {
                        data = fullJson.getJSONObject("before");
                    }

                    // 转换为实体类
                    PayOrderDO payOrderDO = data.toJavaObject(PayOrderDO.class);
                    payOrderDO.setOp(op);
                    return payOrderDO;
                })
                // 2. 现在你可以直接对对象进行操作了
                .filter(payOrderDO -> "c".equals(payOrderDO.getOp()) || "u".equals(payOrderDO.getOp())) // 比如只处理增改
                .print("ParsedData >>> ");

        env.execute("Flink 1.18 Stable CDC Demo");
    }
}