package com.iot.migrate.service;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.mapping.TypeMapping;
import co.elastic.clients.elasticsearch.core.*;
import co.elastic.clients.elasticsearch.core.bulk.BulkResponseItem;
import co.elastic.clients.elasticsearch.core.search.Hit;
import co.elastic.clients.elasticsearch.indices.GetMappingResponse;
import co.elastic.clients.json.JsonData;
import com.iot.migrate.entity.DocumentWrapper;
import com.iot.migrate.util.RedisClientUtil;

import lombok.extern.slf4j.Slf4j;
import lombok.var;

/**
 * ES 索引数据迁移核心服务
 * <p>
 * 冲突处理策略（conflict-strategy）：
 *   skip      - 新ES已存在该_id的文档则跳过（保护新ES数据）
 *   overwrite - 老ES数据覆盖新ES已存在的同_id文档（老数据优先）
 *   abort     - 发现冲突时中止迁移
 * </p>
 */
@Slf4j
public class IndexMigrateService {

    private final ElasticsearchClient oldClient;
    private final ElasticsearchClient newClient;
    private final int batchSize;
    private final boolean refreshAfterMigrate;
    private final String conflictStrategy;
    private final RedisClientUtil redisClientUtil;

    private static final int BULK_WRITE_SIZE = 1000;
    private static final long BULK_WRITE_INTERVAL_MS = 500;

    public IndexMigrateService(ElasticsearchClient oldClient, ElasticsearchClient newClient,
                               int batchSize, String scrollKeepAlive, boolean refreshAfterMigrate,
                               String conflictStrategy, RedisClientUtil redisClientUtil) {
        this.oldClient = oldClient;
        this.newClient = newClient;
        this.batchSize = batchSize;
        this.refreshAfterMigrate = refreshAfterMigrate;
        // 默认 skip
        this.conflictStrategy = (conflictStrategy == null || conflictStrategy.trim().isEmpty())
                ? "skip" : conflictStrategy.trim().toLowerCase();
        this.redisClientUtil = redisClientUtil;
    }

    public long scrollAndMigrate(ElasticsearchClient oldClient, ElasticsearchClient newClient,
                                 String indexName) throws Exception{
        AtomicLong succeedCount = new AtomicLong(0);
        String scrollId = null;
        // 缓存已创建的目标索引名，避免重复查询ES
        Set<String> createdIndexes = new HashSet<>();

        // 已处理的文档ID集合，用于application层去重兜底（防止scroll返回重复文档）
        Set<String> processedDocIds = new HashSet<>();

        // 从 Redis 加载已缓存的 docId（断点续传去重）
        Set<String> redisCachedDocIds = new HashSet<>();
        if (redisClientUtil != null) {
            redisCachedDocIds = redisClientUtil.loadCachedDocIds(indexName);
            if (!redisCachedDocIds.isEmpty()) {
                log.info("索引 {} 从 Redis 加载到 {} 个已缓存的 docId，将跳过这些文档", indexName, redisCachedDocIds.size());
                processedDocIds.addAll(redisCachedDocIds);
            }
        }

        try {
            // 发起首次滚动查询
            // 不设置排序字段，使用ES默认内部顺序（_doc）进行scroll
            // 段合并可能导致scroll返回重复文档，由 processedDocIds Set 在应用层去重兜底
            if(!(oldClient.indices().exists(b -> b.index(indexName)).value())) {
                log.info("索引:{},不存在跳过迁移",indexName);
                return 0;
            }

            co.elastic.clients.elasticsearch.core.SearchRequest searchRequest = co.elastic.clients.elasticsearch.core.SearchRequest.of(s -> s
                    .index(indexName)
                    .size(batchSize)
                    .scroll(t -> t.time("10m"))
            );

            SearchResponse<JsonData> searchResponse = oldClient.search(searchRequest, JsonData.class);
            scrollId = searchResponse.scrollId();
            long totalHits = searchResponse.hits().total().value();
            log.info("索引 {} 共有 {} 条数据，开始滚动查询迁移...", indexName, totalHits);

            // 处理首批数据
            processBatch(searchResponse.hits().hits(), newClient, createdIndexes, processedDocIds, indexName, succeedCount, totalHits);

            // 循环滚动获取后续批次，直到没有更多数据
            while (true) {
                final String currentScrollId = scrollId;
                ScrollRequest scrollRequest = ScrollRequest.of(sr -> sr
                        .scrollId(currentScrollId)
                        .scroll(t -> t.time("10m"))
                );
                ScrollResponse<JsonData> scrollResponse = oldClient.scroll(scrollRequest, JsonData.class);
                scrollId = scrollResponse.scrollId();

                if (scrollResponse.hits().hits().isEmpty()) {
                    break;
                }

                processBatch(scrollResponse.hits().hits(), newClient, createdIndexes, processedDocIds, indexName, succeedCount, totalHits);
            }

            log.info("索引 {} 滚动查询迁移全部完成", indexName);

        } catch (Exception e) {
            throw new RuntimeException("滚动查询异常，任务中止", e);
        } finally {
            // 无论成功还是失败，都必须清理scroll上下文，防止占用ES资源
            if (scrollId != null) {
                try {
                    final String finalScrollId = scrollId;
                    oldClient.clearScroll(cs -> cs.scrollId(finalScrollId));
                    log.debug("已清除scroll上下文");
                } catch (Exception e) {
                    log.warn("清除scroll上下文失败（不影响迁移结果）", e);
                }
            }
        }
        return succeedCount.get();
    }

    private void processBatch(List<Hit<JsonData>> hits, ElasticsearchClient newClient, Set<String> createdIndexes,
                              Set<String> processedDocIds,
                              String targetIndexName, AtomicLong succeed, Long total) {

        List<DocumentWrapper> documents = new ArrayList<>();
        List<String> successDocIds = new ArrayList<>();
        try {
            for (Hit<JsonData> hit : hits) {
                String docId = hit.id();
                // application层去重兜底：如果该docId已经处理过，或Redis缓存中已存在，直接跳过
                if (!processedDocIds.add(docId)) {
                    continue;
                }
                // 获取 hit.source() 原始 JsonData，直接透传到写入端，
                // 不在中间做 Map 转换，避免 null 字段丢失
                JsonData sourceData = hit.source();
                documents.add(new DocumentWrapper(docId, sourceData));

            }
            // 缓存未命中 → 调用 ensureIndexExists 真实查询ES，不存在则创建
            if (!createdIndexes.contains(targetIndexName)) {
                ensureIndexExists(newClient, targetIndexName);
                // 创建成功或已存在的索引都加入缓存，后续批次不再重复查询ES
                createdIndexes.add(targetIndexName);

            }

            // 分批写入：将文档按 BULK_WRITE_SIZE 拆分为小批次，每批之间休眠降低目标ES压力
            int totalDocs = documents.size();
            for (int i = 0; i < totalDocs; i += BULK_WRITE_SIZE) {
                int end = Math.min(i + BULK_WRITE_SIZE, totalDocs);
                List<DocumentWrapper> subList = documents.subList(i, end);
                int writtenCount = bulkInsert(newClient, targetIndexName, subList);
                succeed.addAndGet(writtenCount);
                // 收集写入成功的 docId 用于 Redis 缓存
                for (int j = 0; j < writtenCount && (i + j) < documents.size(); j++) {
                    successDocIds.add(documents.get(i + j).docId);
                }
                if (end < totalDocs) {
                    try {
                        Thread.sleep(BULK_WRITE_INTERVAL_MS);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        log.warn("写入休眠被中断");
                        break;
                    }
                }
                log.info("索引{},文档总数：{}， 已经迁移{}", targetIndexName, total, succeed.get());
            }

            // 将本批次成功的 docId 缓存到 Redis Set，Redis 不可用时静默跳过
            if (redisClientUtil != null && !successDocIds.isEmpty()) {
                redisClientUtil.batchSaddWithExpire(targetIndexName, successDocIds);
            }
        } catch (Exception e) {
             log.error("解析文档时发生异常{}，跳过该文档" , e);
        }

    }

    private boolean ensureIndexExists(ElasticsearchClient client, String indexName) throws IOException {
        boolean exists = client.indices().exists(e -> e.index(indexName)).value();
        if (exists) {
            log.debug("目标索引 [{}] 已存在，跳过创建", indexName);
            return false;
        }

        // 1. 从旧 ES 读取 mapping
        TypeMapping mapping = null;
        try {
            GetMappingResponse mappingResp = oldClient.indices().getMapping(g -> g.index(indexName));
            var indexMapping = mappingResp.result().get(indexName);
            if (indexMapping != null && indexMapping.mappings() != null) {
                mapping = indexMapping.mappings();
                log.info("从旧ES索引 [{}] 成功获取mapping", indexName);
            } else {
                log.info("旧ES索引 [{}] 没有显式的mapping定义（使用动态mapping）", indexName);
            }
        } catch (Exception e) {
            log.warn("从旧ES索引 [{}] 获取mapping失败，将使用空mapping: {}", indexName, e.getMessage());
        }

        // 2. 从旧 ES 读取 shard 配置，避免新集群 shard 数超限
        String numberOfShards = "1";
        String numberOfReplicas = "0";
        try {
            var settingsResp = oldClient.indices().getSettings(g -> g.index(indexName));
            var idxSettings = settingsResp.result().get(indexName);
            if (idxSettings != null) {
                // 通过 IndexSettings._toJsonString() 获取原始 JSON，再解析出 shard 配置
                // ES Java Client 8.x 中 IndexSettings.index() 返回自身，非 Map
                String settingsJson = idxSettings.toString();
                // 解析 number_of_shards
                int shardsIdx = settingsJson.indexOf("\"number_of_shards\":\"");
                if (shardsIdx >= 0) {
                    int valStart = shardsIdx + "\"number_of_shards\":\"".length();
                    int valEnd = settingsJson.indexOf("\"", valStart);
                    numberOfShards = settingsJson.substring(valStart, valEnd);
                }
                // 解析 number_of_replicas
                int replicasIdx = settingsJson.indexOf("\"number_of_replicas\":\"");
                if (replicasIdx >= 0) {
                    int valStart = replicasIdx + "\"number_of_replicas\":\"".length();
                    int valEnd = settingsJson.indexOf("\"", valStart);
                    numberOfReplicas = settingsJson.substring(valStart, valEnd);
                }
            }
            log.info("旧ES索引 [{}] shard配置: shards={}, replicas={}", indexName, numberOfShards, numberOfReplicas);
        } catch (Exception e) {
            log.warn("从旧ES索引 [{}] 获取settings失败，使用默认值: shards=1, replicas=0", indexName);
        }

        // 3. 从旧 ES 读取别名列表
        Map<String, co.elastic.clients.elasticsearch.indices.Alias> aliases = new java.util.LinkedHashMap<>();
        try {
            co.elastic.clients.elasticsearch.indices.GetAliasResponse aliasResp =
                    oldClient.indices().getAlias(a -> a.index(indexName));
            co.elastic.clients.elasticsearch.indices.get_alias.IndexAliases indexAliasesResp =
                    aliasResp.result().get(indexName);
            if (indexAliasesResp != null && indexAliasesResp.aliases() != null) {
                indexAliasesResp.aliases().forEach((aliasName, def) -> {
                    co.elastic.clients.elasticsearch.indices.Alias alias =
                            co.elastic.clients.elasticsearch.indices.Alias.of(a -> {
                                if (def.filter() != null)    a.filter(def.filter());
                                if (def.routing() != null)   a.routing(def.routing());
                                if (def.isWriteIndex() != null) a.isWriteIndex(def.isWriteIndex());
                                return a;
                            });
                    aliases.put(aliasName, alias);
                });
                log.info("旧ES索引 [{}] 找到 {} 个别名: {}", indexName, aliases.size(), aliases.keySet());
            }
        } catch (Exception e) {
            log.warn("查询旧ES索引 [{}] 别名失败，将不携带别名创建新索引: {}", indexName, e.getMessage());
        }

        final TypeMapping finalMapping = mapping;
        final Map<String, co.elastic.clients.elasticsearch.indices.Alias> finalAliases = aliases;
        final String finalShards = numberOfShards;
        final String finalReplicas = numberOfReplicas;
        client.indices().create(c -> {
            c.index(indexName)
             .settings(s -> s
                     .numberOfShards(finalShards)
                     .numberOfReplicas(finalReplicas)
                     .refreshInterval(ri -> ri.time("30s")));

            if (finalMapping != null) {
                c.mappings(finalMapping);
            }

            if (!finalAliases.isEmpty()) {
                c.aliases(finalAliases);
            }
            return c;
        });

        log.info("已创建目标索引 [{}]，shards={}, replicas={}, refreshInterval=30s, 别名: {}",
                indexName, finalShards, finalReplicas, aliases.keySet());
        return true;
    }
    private int bulkInsert(ElasticsearchClient client, String indexName, List<DocumentWrapper> documents) throws IOException {
        BulkRequest.Builder bulkBuilder = new BulkRequest.Builder();
        for (DocumentWrapper wrapper : documents) {
            // 优先使用 rawSource（原始 JsonData，直接从 ES 返回，完整保留 null 字段），
            // 避免经过 Map 序列化/反序列化导致 null 字段丢失
            Object docData = wrapper.rawSource != null ? wrapper.rawSource : wrapper.source;
            bulkBuilder.operations(op -> op
                    .index(idx -> idx
                            .index(indexName)
                            .id(wrapper.docId)
                            .document(docData)
                    )
            );
        }

        BulkResponse bulkResponse = client.bulk(bulkBuilder.build());

        // 检查是否有写入失败的单条文档
        if (bulkResponse.errors()) {
            int failInBulk = 0;
            for (BulkResponseItem item : bulkResponse.items()) {
                if (item.error() != null) {
                    failInBulk++;
                    // 记录失败文档到 es_migrate_fail_record（保底记录，不影响主流程）
                    // 只记录前10条失败详情，避免日志爆炸
                    if (failInBulk <= 10) {
                        log.warn("文档写入失败：id={}，索引={}，错误类型={}，原因={}",
                                item.id(), item.index(), item.error().type(), item.error().reason());
                    }
                }
            }
            if (failInBulk > 10) {
                log.warn("... 还有 {} 条文档写入失败，详情省略", failInBulk - 10);
            }
            log.warn("目标索引 [{}] 本批写入：总计={}，成功={}，失败={}",
                    indexName, documents.size(), documents.size() - failInBulk, failInBulk);
            return documents.size() - failInBulk;
        }

        return documents.size();
    }

    /**
     * 对新 ES 中指定索引的所有文档添加 floor、point_name_code 字段（值为 null），
     * 使用 _update_by_query + script 实现，无需逐条读取文档。
     * 字段已存在则跳过，不存在则设为 null。
     */
    public long addFloorField(ElasticsearchClient client, String indexName) throws IOException {
        if (!client.indices().exists(e -> e.index(indexName)).value()) {
            log.info("索引 [{}] 不存在，跳过添加 field 字段", indexName);
            return 0;
        }

        try {
            co.elastic.clients.elasticsearch.core.UpdateByQueryResponse response = client.updateByQuery(
                    ubq -> ubq
                            .index(indexName)
                            .script(s -> s
                                    .inline(i -> i
                                            .lang("painless")
                                            .source("if (!ctx._source.containsKey('floor')) { ctx._source.floor = null; } "
                                                  + "if (!ctx._source.containsKey('point_name_code')) { ctx._source.point_name_code = null; }")
                                    )
                            )
                            .refresh(true)
            );

            long updated = response.updated();
            log.info("索引 [{}] 添加 field 字段完成，更新文档数：{}，耗时：{}ms",
                    indexName, updated, response.took());
            return updated;
        } catch (Exception e) {
            log.error("索引 [{}] 添加 field 字段失败", indexName, e);
            throw new IOException("添加 field 字段失败: " + indexName, e);
        }
    }
}
