package com.stz;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.ververica.cdc.connectors.mysql.source.MySqlSource;
import com.ververica.cdc.connectors.mysql.table.StartupOptions;
import com.ververica.cdc.debezium.JsonDebeziumDeserializationSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.configuration.WebOptions;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;

/**
 * Hello world!
 *
 */
public class App2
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
                .hostname("localhost")        // 数据库地址
                .port(3306)                   // 端口
                .databaseList("test")   // 监听的数据库名
                .tableList("test.user") // 监听的表名 (必须带库名: db.table)
                .username("canal")             // 用户名
                .password("canal")           // 密码 (请修改为你自己的密码)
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

        DataStreamSource<String> sourceStream = env.fromSource(mySqlSource, WatermarkStrategy.noWatermarks(), "MySQL-CDC");

        // 将JSON字符串转换为User对象
        SingleOutputStreamOperator<User> userStream = sourceStream.map(new MapFunction<String, User>() {
            @Override
            public User map(String jsonStr) throws Exception {
                JSONObject jsonObject = JSON.parseObject(jsonStr);
                JSONObject data = jsonObject.getJSONObject("after");
                
                User user = new User();
                user.setId(data.getInteger("id"));
                user.setDeptId(data.getInteger("dept_id"));
                user.setName(data.getString("name"));
                user.setAge(data.getInteger("age"));
                user.setOp(jsonObject.getString("op")); // 操作类型：c(创建), u(更新), d(删除)
                
                return user;
            }
        });

        // 按部门统计人数
        SingleOutputStreamOperator<Tuple2<Integer, Integer>> deptCountStream = userStream
                .filter(user -> user.getOp() != null && !"d".equals(user.getOp())) // 过滤掉删除操作
                .filter(user->user.getDeptId() != null)
                .keyBy((KeySelector<User, Integer>) user -> user.getDeptId())
                .map(new MapFunction<User, Tuple2<Integer, Integer>>() {
                    @Override
                    public Tuple2<Integer, Integer> map(User user) throws Exception {
                        return new Tuple2<>(user.getDeptId(), 1);
                    }
                })
                .keyBy(tuple -> tuple.f0)
                .reduce((tuple1, tuple2) -> new Tuple2<>(tuple1.f0, tuple1.f1 + tuple2.f1));

        // 输出统计结果
        deptCountStream.addSink(new SinkFunction<Tuple2<Integer, Integer>>() {
            @Override
            public void invoke(Tuple2<Integer, Integer> value, Context context) throws Exception {
                System.out.println("部门ID: " + value.f0 + ", 人数: " + value.f1);
            }
        });

        env.execute("Flink MySQL CDC - User统计按部门");
    }
}