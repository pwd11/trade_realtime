package com.gbu.pwd.trade.realtime.common.bean;

import com.alibaba.fastjson.annotation.JSONField;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;

import java.math.BigDecimal;
import java.util.Set;

/**
 * @author Felix
 * @date 2024/6/13
 */
@Data
@AllArgsConstructor
@Builder
public class TradeProvinceOrderBean {
    String stt;
    String edt;
    String curDate;
    String provinceId;
    @Builder.Default
    String provinceName = "";

    Long orderCount;
    BigDecimal orderAmount;

    @JSONField(serialize = false)
    Long ts;

    @JSONField(serialize = false)
    Set<String> orderIdSet;
}

