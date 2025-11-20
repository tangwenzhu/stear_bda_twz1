package com.func;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;


public class ProcessFixJsonData extends ProcessFunction<String, JSONObject> {

//    private static final OutputTag<String> ERROR_PARSE_JSON_DATA_TAG = new OutputTag<String>("ERROR_PARSE_JSON_DATA_TAG"){};

    public ProcessFixJsonData(OutputTag<String> errorParseJsonDataTag) {

    }

    @Override
    public void processElement(String data, ProcessFunction<String, JSONObject>.Context context, Collector<JSONObject> collector) throws Exception {

        try{
            JSONObject jsonObject = JSON.parseObject(data);
            collector.collect(jsonObject);

        }catch (Exception e){
            e.printStackTrace();

        }
    }
}
