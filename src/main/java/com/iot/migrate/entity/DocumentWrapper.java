package com.iot.migrate.entity;

import co.elastic.clients.json.JsonData;

import java.util.Map;

/**
 * @description: 文档包装类，同时持有原始 JsonData（保留 null 字段）和 Map 表示
 * @author: zgw
 * @date: 2026/6/3
 */
public class DocumentWrapper {
    public String docId;
    public Map<String, Object> source;
    /** 原始 JsonData，直接来自 ES 返回的 hit.source()，完整保留 null 值字段 */
    public JsonData rawSource;

    public DocumentWrapper(String docId, Map<String, Object> source) {
        this.docId = docId;
        this.source = source;
    }

    public DocumentWrapper(String docId, JsonData rawSource) {
        this.docId = docId;
        this.rawSource = rawSource;
        this.source = null;
    }

}
