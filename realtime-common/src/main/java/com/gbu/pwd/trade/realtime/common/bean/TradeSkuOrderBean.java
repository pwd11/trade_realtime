package com.gbu.pwd.trade.realtime.common.bean;

import com.alibaba.fastjson.annotation.JSONField;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

/**
 * @author Felix
 * @date 2024/6/12
 */
@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class TradeSkuOrderBean {
    String stt;
    String edt;
    String curDate;
    String trademarkId;
    String trademarkName;
    String category1Id;
    String category1Name;
    // 婵炲瓨绮岄惉鍏碱殽閸ヮ剙浼犲ù锝夌細椤?ID
    String category2Id;
    // 婵炲瓨绮岄惉鍏碱殽閸ヮ剙浼犲ù锝夌細椤箓鏌涘顒傂ょ悮?
    String category2Name;
    String category3Id;
    String category3Name;
    // sku_id
    String skuId;
    String skuName;
    // spu_id
    String spuId;
    String spuName;
    BigDecimal originalAmount;
    BigDecimal activityReduceAmount;
    BigDecimal couponReduceAmount;
    BigDecimal orderAmount;
    @JSONField(serialize = false)
    Long ts;
}


