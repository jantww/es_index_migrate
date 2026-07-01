# 项目记忆

## ES索引迁移工具关键约定
- iot-index-migrate项目：Java 1.8，maven-shade-plugin打包为Fat JAR
- 迁移时**必须从旧ES获取mapping并应用到新索引创建请求**，否则ES动态映射会导致字段类型不一致
- 常见类型偏差：keyword→text+keyword、integer→long、date→text+keyword
- 使用ES Java API Client 8.x（co.elastic.clients.elasticsearch包）
