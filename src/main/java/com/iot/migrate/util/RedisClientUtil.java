package com.iot.migrate.util;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;
import redis.clients.jedis.Pipeline;

import com.iot.migrate.config.MigrateConfig.RedisConfig;

import lombok.extern.slf4j.Slf4j;

/**
 * Redis 工具类 - 封装 Jedis 连接池
 * <p>
 * 用于迁移过程中缓存已处理的 docId 到 Redis Set，支持：
 * - Pipeline 批量 SADD（减少网络往返）
 * - 每批写入后 EXPIRE 续期（防止长任务 key 过期）
 * - 异常静默处理（Redis 不可用时不影响 ES 迁移主流程）
 * </p>
 */
@Slf4j
public class RedisClientUtil {

    private final JedisPool jedisPool;
    private final String keyPrefix;
    private final int expireSeconds;

    /**
     * 根据 yml 配置创建 RedisClientUtil
     *
     * @param config Redis 配置
     * @return RedisClientUtil 实例
     */
    public static RedisClientUtil create(RedisConfig config) {
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(8);
        poolConfig.setMaxIdle(4);
        poolConfig.setMinIdle(1);
        poolConfig.setMaxWaitMillis(3000);

        JedisPool pool;
        if (config.getPassword() != null && !config.getPassword().isEmpty()) {
            pool = new JedisPool(poolConfig, config.getHost(), config.getPort(),
                    config.getTimeout(), config.getPassword(), config.getDatabase());
        } else {
            pool = new JedisPool(poolConfig, config.getHost(), config.getPort(),
                    config.getTimeout(), null, config.getDatabase());
        }

        log.info("Redis 连接池初始化完成: {}:{}", config.getHost(), config.getPort());
        return new RedisClientUtil(pool, config.getKeyPrefix(), config.getExpireSeconds());
    }

    private RedisClientUtil(JedisPool jedisPool, String keyPrefix, int expireSeconds) {
        this.jedisPool = jedisPool;
        this.keyPrefix = keyPrefix;
        this.expireSeconds = expireSeconds;
    }

    /**
     * 构造 Redis key：migrate:docId:{indexName}
     */
    public String buildKey(String indexName) {
        return keyPrefix + indexName;
    }

    /**
     * 批量将 docId 添加到 Redis Set，并续期过期时间
     * <p>
     * 使用 Pipeline 一次性发送所有 SADD + EXPIRE 命令，减少网络往返。
     * Redis 不可用时返回 false，不影响主流程。
     * </p>
     *
     * @param indexName 索引名（用作 key 的一部分）
     * @param docIds    本批次处理成功的 docId 列表
     * @return true=写入成功，false=Redis 不可用
     */
    public boolean batchSaddWithExpire(String indexName, List<String> docIds) {
        if (docIds == null || docIds.isEmpty()) {
            return true;
        }

        String key = buildKey(indexName);

        try (Jedis jedis = jedisPool.getResource()) {
            Pipeline pipeline = jedis.pipelined();

            // 批量 SADD
            for (String docId : docIds) {
                pipeline.sadd(key, docId);
            }

            // 续期过期时间（每批都续期，保证长任务不会中途过期）
            pipeline.expire(key, expireSeconds);

            // 一次性发送
            pipeline.sync();
            log.debug("Redis 缓存 docId: index={}, 数量={}, key={}", indexName, docIds.size(), key);
            return true;

        } catch (Exception e) {
            log.warn("Redis 写入失败，跳过本批 docId 缓存（不影响迁移）: index={}, key={}", indexName, key);
            return false;
        }
    }

    /**
     * 从 Redis Set 中读取已缓存的全部 docId
     * <p>
     * 用于任务启动时恢复已迁移的 docId，实现断点续传去重。
     * Redis 不可用时返回空 Set，不影响主流程。
     * </p>
     *
     * @param indexName 索引名
     * @return docId 的 Set，Redis 不可用时返回空 Set
     */
    public Set<String> loadCachedDocIds(String indexName) {
        String key = buildKey(indexName);
        try (Jedis jedis = jedisPool.getResource()) {
            Set<String> result = jedis.smembers(key);
            log.info("从 Redis 加载已缓存的 docId: index={}, 数量={}, key={}", indexName, result.size(), key);
            return result;
        } catch (Exception e) {
            log.warn("Redis 读取失败，跳过缓存加载（不影响迁移）: index={}, key={}", indexName, key);
            return new HashSet<>();
        }
    }

    /**
     * 判断 Redis 中是否存在该索引的缓存 key
     */
    public boolean hasCachedDocIds(String indexName) {
        String key = buildKey(indexName);
        try (Jedis jedis = jedisPool.getResource()) {
            return jedis.exists(key);
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * 判断 Redis 连接是否可用
     */
    public boolean ping() {
        try (Jedis jedis = jedisPool.getResource()) {
            return "PONG".equals(jedis.ping());
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * 关闭连接池
     */
    public void close() {
        if (jedisPool != null && !jedisPool.isClosed()) {
            jedisPool.close();
            log.info("Redis 连接池已关闭");
        }
    }
}
