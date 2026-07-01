package com.iot.migrate;

import java.util.List;

import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.elasticsearch.client.RestClient;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.json.jackson.JacksonJsonpMapper;
import co.elastic.clients.transport.ElasticsearchTransport;
import co.elastic.clients.transport.rest_client.RestClientTransport;

import com.iot.migrate.config.MigrateConfig;
import com.iot.migrate.service.IndexMigrateService;
import com.iot.migrate.util.RedisClientUtil;

import lombok.extern.slf4j.Slf4j;

/**
 * ES 索引数据迁移 - 手动触发入口
 * <p>
 * 直接运行 main 方法即可启动迁移。
 * 索引列表从 es索引迁移.xlsx 中读取（处理方式为"迁移"的索引）。
 * ES 地址等配置在 application.yml 中。
 * </p>
 */
@Slf4j
public class MigrateStarter {

    public static void main(String[] args) {
        log.info("==============================================");
        log.info("    ES 索引数据迁移工具 v2.0.0");
        log.info("==============================================");

        // 1. 加载配置（yml + excel）
        MigrateConfig config = MigrateConfig.load();

        List<String> indexList = config.getMigrateIndices();
        if (indexList.isEmpty()) {
            log.error("未找到需要迁移的索引！请检查 es索引迁移.xlsx 中是否有处理方式为\"迁移\"的索引");
            return;
        }

        log.info("待迁移索引列表（共 {} 个）:", indexList.size());
        for (int i = 0; i < indexList.size(); i++) {
            log.info("  {}. {}", i + 1, indexList.get(i));
        }
        log.info("旧ES地址: {}:{}", config.getOldEs().getScheme(), config.getOldEs().getHosts());
        log.info("新ES地址: {}:{}", config.getNewEs().getScheme(), config.getNewEs().getHosts());
        log.info("批量大小: {}", config.getBatchSize());
        log.info("冲突策略: {}", config.getConflictStrategy());

        // 2. 创建 ES 客户端
        RestClient oldRestClient = createRestClient(config.getOldEs());
        RestClient newRestClient = createRestClient(config.getNewEs());

        ElasticsearchTransport oldTransport = new RestClientTransport(oldRestClient, new JacksonJsonpMapper());
        ElasticsearchTransport newTransport = new RestClientTransport(newRestClient, new JacksonJsonpMapper());
        ElasticsearchClient oldClient = new ElasticsearchClient(oldTransport);
        ElasticsearchClient newClient = new ElasticsearchClient(newTransport);

        // 初始化 Redis（用于缓存已迁移的 docId）
        RedisClientUtil redisClientUtil = null;
        try {
//            redisClientUtil = RedisClientUtil.create(config.getRedis());
            log.info("Redis 连接测试: {}", redisClientUtil.ping() ? "成功" : "失败");
        } catch (Exception e) {
            log.warn("Redis 初始化失败，将跳过 docId 缓存（不影响迁移）: {}", e.getMessage());
        }

        // 3. 执行迁移
        try {
            IndexMigrateService migrateService = new IndexMigrateService(
                    oldClient, newClient,
                    config.getBatchSize(),
                    config.getScrollKeepAlive(),
                    config.isRefreshAfterMigrate(),
                    config.getConflictStrategy(),
                    redisClientUtil);

            long totalSuccess = 0;
            int failCount = 0;

            for (String indexName : indexList) {
                try {
                    long count = migrateService.scrollAndMigrate(oldClient, newClient, indexName);
                    totalSuccess += count;
                } catch (Exception e) {
                    log.error("迁移索引 [{}] 失败", indexName, e);
                    failCount++;
                }
            }

            log.info("==============================================");
            log.info("  全部迁移完成！成功迁移 {} 条文档，失败 {} 个索引", totalSuccess, failCount);
            log.info("==============================================");

        } finally {
            try { oldTransport.close(); } catch (Exception ignored) {}
            try { newTransport.close(); } catch (Exception ignored) {}
            try { oldRestClient.close(); } catch (Exception ignored) {}
            try { newRestClient.close(); } catch (Exception ignored) {}
            if (redisClientUtil != null) {
                try { redisClientUtil.close(); } catch (Exception ignored) {}
            }
        }
    }

    private static RestClient createRestClient(MigrateConfig.EsNode node) {
        String[] hostArr = node.getHosts().split(",");
        HttpHost[] hosts = new HttpHost[hostArr.length];
        for (int i = 0; i < hostArr.length; i++) {
            String host = hostArr[i].trim();
            String[] parts = host.split(":");
            String hostname = parts[0];
            int port = parts.length > 1 ? Integer.parseInt(parts[1]) : 9200;
            hosts[i] = new HttpHost(hostname, port, node.getScheme());
        }

        return RestClient.builder(hosts)
                .setRequestConfigCallback(requestConfigBuilder -> requestConfigBuilder
                        .setConnectTimeout(node.getConnectTimeout())
                        .setSocketTimeout(node.getSocketTimeout()))
                .setHttpClientConfigCallback(httpClientBuilder -> {
                    if (node.getUsername() != null && !node.getUsername().isEmpty()) {
                        CredentialsProvider credentialsProvider = new BasicCredentialsProvider();
                        credentialsProvider.setCredentials(
                                AuthScope.ANY,
                                new UsernamePasswordCredentials(node.getUsername(), node.getPassword()));
                        httpClientBuilder.setDefaultCredentialsProvider(credentialsProvider);
                    }
                    return httpClientBuilder;
                })
                .build();
    }
}
