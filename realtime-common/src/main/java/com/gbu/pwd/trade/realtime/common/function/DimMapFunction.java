package com.gbu.pwd.trade.realtime.common.function;

import com.alibaba.fastjson.JSONObject;
import com.gbu.pwd.trade.realtime.common.bean.DimJoinFunction;
import com.gbu.pwd.trade.realtime.common.constant.Constant;
import com.gbu.pwd.trade.realtime.common.util.HBaseUtil;
import com.gbu.pwd.trade.realtime.common.util.RedisUtil;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.hadoop.hbase.client.Connection;
import redis.clients.jedis.Jedis;

/**
 * @author Felix
 * @date 2024/6/12
 */
public abstract class DimMapFunction<T> extends RichMapFunction<T,T> implements DimJoinFunction<T> {
    private Connection hbaseConn;
    private Jedis jedis;

    @Override
    public void open(Configuration parameters) throws Exception {
        hbaseConn = HBaseUtil.getHBaseConnection();
        jedis = RedisUtil.getJedis();
    }

    @Override
    public void close() throws Exception {
        HBaseUtil.closeHBaseConnection(hbaseConn);
        RedisUtil.closeJedis(jedis);
    }
    @Override
    public T map(T obj) throws Exception {
        String key = getRowKey(obj);
        JSONObject dimJsonObj = RedisUtil.readDim(jedis, getTableName(), key);
        if(dimJsonObj != null){
            System.out.println("~~~ Redis hit: " + getTableName() + ", rowKey=" + key + " ~~~");
        }else{
            dimJsonObj = HBaseUtil.getRow(hbaseConn, Constant.HBASE_NAMESPACE,getTableName(),key,JSONObject.class);
            if(dimJsonObj != null){
                System.out.println("~~~ HBase hit: " + getTableName() + ", rowKey=" + key + " ~~~");
                RedisUtil.writeDim(jedis,getTableName(),key,dimJsonObj);
            }else{
                System.out.println("~~~ Dim miss: " + getTableName() + ", rowKey=" + key + " ~~~");
            }
        }
        if(dimJsonObj != null){
            addDims(obj,dimJsonObj);
        }
        return obj;
    }


}

