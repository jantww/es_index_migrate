# 工作记忆

## 项目：ES索引数据迁移工具 (iot_index_old_to_new)

### 技术栈
- Java 1.8 + Maven，纯 Java 项目（无 Spring Boot）
- Elasticsearch 7.9.3 High Level Rest Client
- SnakeYAML 读取配置、FastJSON、Lombok、SLF4J+Logback

### 项目结构
```
src/main/java/com/iot/migrate/
├── MigrateStarter.java          # 手动触发入口 main()
├── config/MigrateConfig.java    # 从 application.yml 读取配置
├── service/IndexMigrateService.java  # 核心迁移逻辑
└── util/EsClientUtil.java       # ES 客户端创建/关闭
```

### ES 7.9.3 API 兼容性经验（踩坑记录）
- `GetAliasesRequest` 在 `org.elasticsearch.action.admin.indices.alias.get` 包下
- `client.indices().getAlias()` 返回 `org.elasticsearch.client.GetAliasesResponse`（不是 action 包的），`getAliases()` 返回 `Map<String, Set<AliasMetadata>>`
- `GetMappingsResponse.mappings()` 返回双层 `ImmutableOpenMap<String, ImmutableOpenMap<String, MappingMetadata>>`
- `ImmutableOpenMap` 没有 `entrySet()`、`valueAt()`，需用 `keys().toArray()` + `get(key)`
- `GetSettingsResponse.getIndexToSettings().get(indexName)` 返回 `Settings`，没有 `getAsMap()`，需手动遍历 `keySet()`
- `TimeValue` 不带内部 `TimeUnit`，用 `new TimeValue(5, java.util.concurrent.TimeUnit.MINUTES)`
- `GetIndexRequest` 用 `setIndices()` 或 `indices()` 方法设置索引名

### 功能特性
- Scroll 批量迁移，保留原始 _id
- 自动创建索引（复制 mapping + settings + 别名）
- 冲突检测：支持 skip/overwrite/abort 三种策略（通过 mget 批量检测 _id 是否存在）
- 配置化：ES地址、索引列表、批量大小、冲突策略均可配置
