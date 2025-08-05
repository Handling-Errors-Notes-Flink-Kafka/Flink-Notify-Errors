package com.notify;
import com.notify.process.NotifyJobProcessFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.SourceFunction;

public class CheckRunningJob {

    public static String[]arrURL={"http://localhost:8081/"};

    public static int TIME_OUT=60;
    static String JOB_NAME = "CheckRunningJob";

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<Tuple2<String, String>> inputStream = env.addSource(new StreamGenerator());

        DataStream<Tuple2<String, String>> stream = inputStream
                .keyBy(value -> value.f0)
                .process(new NotifyJobProcessFunction(arrURL));

        env.execute(JOB_NAME);

    }

    public static class StreamGenerator implements SourceFunction<Tuple2<String,String>> {

        boolean flag = true;

        @Override
        public void run(SourceContext<Tuple2<String ,String>> ctx) throws Exception {
            while(flag) {
                ctx.collect(new Tuple2<>("id","status"));
                Thread.sleep(TIME_OUT*1000);
            }
            ctx.close();
        }

        @Override
        public void cancel() {
            flag = false;

        }

    }

}
