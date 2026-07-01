package com.iot.migrate;

/**
 * Excel 文件类型枚举
 */
public enum FileType {

    /** 索引迁移 Excel */
    MIGRATE("es索引迁移.xlsx"),
    /** 楼层 Excel */
    FIELD("字段修复.xlsx");

    private final String fileName;

    FileType(String fileName) {
        this.fileName = fileName;
    }

    public String getFileName() {
        return fileName;
    }
}
