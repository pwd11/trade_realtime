package com.gbu.pwd.trade.realtime.common.bean;

import com.alibaba.fastjson.annotation.JSONField;
import lombok.AllArgsConstructor;
import lombok.Data;

/**
 * @author Felix
 * @date 2024/6/11
 */
@Data
@AllArgsConstructor
public class TrafficHomeDetailPageViewBean {
    String stt;
    String edt;
    String curDate;
    Long homeUvCt;
    Long goodDetailUvCt;
    @JSONField(serialize = false)
    Long ts;
}

