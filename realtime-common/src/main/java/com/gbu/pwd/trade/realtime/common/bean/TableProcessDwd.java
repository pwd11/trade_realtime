package com.gbu.pwd.trade.realtime.common.bean;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * @author Felix
 * @date 2024/6/06
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class TableProcessDwd {
    String sourceTable;

    String sourceType;

    String sinkTable;

    String sinkColumns;

    String op;
}

