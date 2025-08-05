package com.notify.process;

import com.notify.helper.NotifyJobProcessHelper;
import com.notify.model.*;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import static com.notify.helper.NotifyJobProcessHelper.subProcessElements;


public class NotifyJobProcessFunction extends KeyedProcessFunction<String, Tuple2<String, String>,Tuple2<String,String>> {

    protected static NotifyJobProcessHelper.Notify line = new NotifyJobProcessHelper.Notify();
    static ObjectMapper mapper = new ObjectMapper();
    private ValueState<LJob> lJobValueState;
    private ValueState<LJobDetail> lJobDetailValueState;
    private ValueState<LJobException> lJobExceptionValueState;

    private Boolean isFirstTime;

    private final String[] arrURL;


    public NotifyJobProcessFunction(String[] arrURL) {
        this.arrURL = arrURL;
    }


    @Override
    public void open(Configuration parameters) throws Exception {
        lJobValueState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("lJobValueState",
                        LJob.class));
        lJobDetailValueState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("lJobDetailValueState",
                        LJobDetail.class)
        );
        lJobExceptionValueState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("lJobExceptionValueState",
                        LJobException.class)
        );
        isFirstTime = true;
        System.out.println("open");


    }

    @Override
    public void processElement(Tuple2<String, String> value, Context context, Collector<Tuple2<String, String>> collector) throws Exception {
        subProcessElements(arrURL, mapper, lJobValueState, lJobDetailValueState,lJobExceptionValueState, line ,isFirstTime);
        if(isFirstTime){
            isFirstTime = false;
        }
    }

}
