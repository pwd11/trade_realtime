package com.gbu.pwd.trade.realtime.common.bean;

import com.alibaba.fastjson.annotation.JSONField;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * @author Felix
 * @date 2024/6/11
 */
@Data
@AllArgsConstructor
@NoArgsConstructor
public class TrafficPageViewBean {
    private String stt;
    private String edt;
    private String cur_date;
    private String vc;
    private String ch;
    private String ar;
    private String isNew ;

    private Long uvCt;
    private Long svCt;
    private Long pvCt;
    private Long durSum;
    @JSONField(serialize = false)
    private Long ts;
}

