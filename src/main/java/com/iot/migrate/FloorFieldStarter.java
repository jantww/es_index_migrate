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

import lombok.extern.slf4j.Slf4j;

/**
 * 为指定索引添加 floor、point_name_code 字段（值为 null） - 独立入口
 * <p>
 * 直接运行 main 方法即可。
 * 索引列表从 字段修复.xlsx 中读取（第一列 = 索引名，不做处理方式筛选）。
 * 仅操作新 ES，不需要旧 ES 连接。
 * </p>
 */
@Slf4j
public class FloorFieldStarter {

    public static void main(String[] args) {
        log.info("==============================================");
        log.info("    ES 索引添加 field 字段工具");
        log.info("==============================================");

        // 1. 加载配置（yml + 字段修复.xlsx，不筛选处理方式）
        MigrateConfig config = MigrateConfig.load(FileType.FIELD, false);

        List<String> indexList = config.getMigrateIndices();
        if (indexList.isEmpty()) {
            log.error("未找到需要添加字段的索引！请检查 字段修复.xlsx");
            return;
        }

        log.info("待添加 field 字段的索引列表（共 {} 个）:", indexList.size());
        for (int i = 0; i < indexList.size(); i++) {
            log.info("  {}. {}", i + 1, indexList.get(i));
        }
        log.info("新ES地址: {}:{}", config.getNewEs().getScheme(), config.getNewEs().getHosts());

        // 2. 创建新 ES 客户端
        RestClient newRestClient = createRestClient(config.getNewEs());
        ElasticsearchTransport newTransport = new RestClientTransport(newRestClient, new JacksonJsonpMapper());
        ElasticsearchClient newClient = new ElasticsearchClient(newTransport);

        // 3. 逐索引添加 floor、point_name_code 字段
        try {
            IndexMigrateService migrateService = new IndexMigrateService(
                    null, newClient,
                    config.getBatchSize(),
                    config.getScrollKeepAlive(),
                    config.isRefreshAfterMigrate(),
                    config.getConflictStrategy(),
                    null);

            long totalUpdated = 0;
            int failCount = 0;

            for (String indexName : indexList) {
                try {
                    long updated = migrateService.addFloorField(newClient, indexName);
                    totalUpdated += updated;
                } catch (Exception e) {
                    log.error("为索引 [{}] 添加 field 字段失败", indexName, e);
                    failCount++;
                }
            }

            log.info("==============================================");
            log.info("  field 字段添加完成！共更新 {} 条文档，失败 {} 个索引", totalUpdated, failCount);
            log.info("==============================================");

        } finally {
            try { newTransport.close(); } catch (Exception ignored) {}
            try { newRestClient.close(); } catch (Exception ignored) {}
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
