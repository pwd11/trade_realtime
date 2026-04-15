package com.gbu.pwd.trade.realtime.common.bean;

import com.alibaba.fastjson.JSONObject;

/**
 * @author Felix
 * @date 2024/6/12
 * 缁村害鍏宠仈闇€瑕佸疄鐜扮殑鎺ュ彛
 */
public interface DimJoinFunction<T> {
    void addDims(T obj, JSONObject dimJsonObj) ;

    String getTableName() ;

    String getRowKey(T obj) ;
}

