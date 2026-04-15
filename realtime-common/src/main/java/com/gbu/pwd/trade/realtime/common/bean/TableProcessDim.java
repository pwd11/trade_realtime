package com.gbu.pwd.trade.realtime.common.bean;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * @author Felix
 * @date 2024/5/27
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class TableProcessDim {
    String sourceTable;

    String sinkTable;

    String sinkColumns;

    String sinkFamily;

    String sinkRowKey;

    String op;

}

