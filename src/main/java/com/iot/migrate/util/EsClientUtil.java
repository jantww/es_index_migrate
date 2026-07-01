package com.iot.migrate.util;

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

import com.iot.migrate.config.MigrateConfig.EsNode;

import lombok.extern.slf4j.Slf4j;

/**
 * ES 8.x Java Client 工具类
 */
@Slf4j
public class EsClientUtil {

    /**
     * 根据 EsNode 配置创建 ElasticsearchClient（ES 8.x 新客户端）
     */
    public static ElasticsearchClient createClient(EsNode node) {
        log.info("创建 ES 客户端: {}:{}", node.getScheme(), node.getHosts());

        String[] hostArr = node.getHosts().split(",");
        HttpHost[] hosts = new HttpHost[hostArr.length];
        for (int i = 0; i < hostArr.length; i++) {
            String host = hostArr[i].trim();
            String[] parts = host.split(":");
            String hostname = parts[0];
            int port = parts.length > 1 ? Integer.parseInt(parts[1]) : 9200;
            hosts[i] = new HttpHost(hostname, port, node.getScheme());
        }

        RestClient restClient = RestClient.builder(hosts)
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

        ElasticsearchTransport transport = new RestClientTransport(restClient, new JacksonJsonpMapper());
        return new ElasticsearchClient(transport);
    }

    /**
     * 关闭客户端
     */
    public static void close(RestClient restClient) {
        if (restClient != null) {
            try {
                restClient.close();
                log.info("ES 客户端已关闭");
            } catch (Exception e) {
                log.warn("关闭 ES 客户端异常", e);
            }
        }
    }
}
