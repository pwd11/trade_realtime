package com.gbu.pwd.trade.realtime.dwd.test;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.util.OutputTag;

/**
 * @author Felix
 * @date 2024/5/29
 * 璇ユ渚嬫紨绀轰簡渚ц緭鍑烘祦鏍囩鍒涘缓闂
 */
public class Test01_OutputTag {
    public static void main(String[] args) {
        //OutputTag<String> dirtyTag = new OutputTag<String>("dirtyTag");
        //OutputTag<String> dirtyTag = new OutputTag<String>("dirtyTag"){};
        OutputTag<String> dirtyTag = new OutputTag<String>("dirtyTag", TypeInformation.of(String.class));
    }
}

