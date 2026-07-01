package com.iot.migrate.entity;

import java.util.Map;

/**
 * @description:
 * @author: zgw
 * @date: 2026/6/3
 */
public class DocumentWrapper {
    public String docId;
    public Map<String, Object> source;

    public DocumentWrapper(String docId, Map<String, Object> source) {
        this.docId = docId;
        this.source = source;
    }

}
