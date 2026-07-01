package com.iot.migrate.config;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import com.iot.migrate.FileType;
import org.apache.poi.ss.usermodel.Cell;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.ss.usermodel.Workbook;
import org.apache.poi.ss.usermodel.WorkbookFactory;
import org.yaml.snakeyaml.Yaml;

import lombok.Data;
import lombok.extern.slf4j.Slf4j;

/**
 * 迁移配置类
 * - ES地址等配置从 application.yml 读取
 * - 索引列表从 es索引迁移.xlsx 读取（第一列=索引名，第四列=处理方式，筛选"迁移"）
 */
@Slf4j
@Data
public class MigrateConfig {

    private EsNode oldEs = new EsNode();
    private EsNode newEs = new EsNode();
    private int batchSize = 5000;
    private String scrollKeepAlive = "5m";
    private boolean refreshAfterMigrate = true;
    private String conflictStrategy = "smart";
    private List<String> migrateIndices = new ArrayList<>();
    private RedisConfig redis = new RedisConfig();

    /** Excel 文件名（classpath 下） */
    private String excelFile = "es索引迁移.xlsx";

    @Data
    public static class EsNode {
        private String hosts = "localhost:9200";
        private String scheme = "http";
        private String username = "";
        private String password = "";
        private int connectTimeout = 5000;
        private int socketTimeout = 60000;
    }

    @Data
    public static class RedisConfig {
        private String host = "localhost";
        private int port = 6379;
        private String password = "";
        private int database = 0;
        private int timeout = 5000;
        private String keyPrefix = "migrate:docId:";
        private int expireSeconds = 86400;
    }

    /**
     * 加载配置：yml + 默认 Excel（es索引迁移.xlsx，筛选"迁移"的索引）
     */
    public static MigrateConfig load() {
        MigrateConfig config = new MigrateConfig();
        config.loadFromYml();
        config.loadIndicesFromExcel(FileType.MIGRATE, true);
        return config;
    }

    /**
     * 按指定文件类型加载配置：yml + 指定 Excel
     *
     * @param fileType      文件类型
     * @param filterMigrate 是否只筛选"迁移"的索引（楼层 Excel 不需要筛选）
     */
    public static MigrateConfig load(FileType fileType, boolean filterMigrate) {
        MigrateConfig config = new MigrateConfig();
        config.loadFromYml();
        config.loadIndicesFromExcel(fileType, filterMigrate);
        return config;
    }

    /**
     * 从 application.yml 加载 ES 地址等配置
     */
    @SuppressWarnings("unchecked")
    private void loadFromYml() {
        Yaml yaml = new Yaml();
        try (InputStream is = MigrateConfig.class.getClassLoader().getResourceAsStream("application.yml")) {
            if (is == null) {
                throw new RuntimeException("classpath 下找不到 application.yml");
            }
            Map<String, Object> root = yaml.load(is);

            Map<String, Object> es = (Map<String, Object>) root.get("es");
            if (es != null) {
                parseEsNode(es.get("old-es"), getOldEs());
                parseEsNode(es.get("new-es"), getNewEs());
            }

            Map<String, Object> migrate = (Map<String, Object>) root.get("migrate");
            if (migrate != null) {
                Object bs = migrate.get("batch-size");
                if (bs != null) setBatchSize(Integer.parseInt(bs.toString()));
                Object sk = migrate.get("scroll-keep-alive");
                if (sk != null) setScrollKeepAlive(sk.toString());
                Object ra = migrate.get("refresh-after-migrate");
                if (ra != null) setRefreshAfterMigrate(Boolean.parseBoolean(ra.toString()));
                Object cs = migrate.get("conflict-strategy");
                if (cs != null) setConflictStrategy(cs.toString());
            }

            Map<String, Object> redisConf = (Map<String, Object>) root.get("redis");
            if (redisConf != null) {
                RedisConfig rc = getRedis();
                if (redisConf.get("host") != null) rc.setHost(redisConf.get("host").toString());
                if (redisConf.get("port") != null) rc.setPort(Integer.parseInt(redisConf.get("port").toString()));
                if (redisConf.get("password") != null) rc.setPassword(redisConf.get("password").toString());
                if (redisConf.get("database") != null) rc.setDatabase(Integer.parseInt(redisConf.get("database").toString()));
                if (redisConf.get("timeout") != null) rc.setTimeout(Integer.parseInt(redisConf.get("timeout").toString()));
                if (redisConf.get("key-prefix") != null) rc.setKeyPrefix(redisConf.get("key-prefix").toString());
                if (redisConf.get("expire-seconds") != null) rc.setExpireSeconds(Integer.parseInt(redisConf.get("expire-seconds").toString()));
            }
        } catch (Exception e) {
            throw new RuntimeException("加载 application.yml 失败", e);
        }
    }

    /**
     * 从 Excel 读取索引列表
     * - 第一列（A列）：索引名
     * - filterMigrate=true 时：第四列（D列）为处理方式，仅收集"迁移"的索引
     * - filterMigrate=false 时：不筛选处理方式，收集所有非空索引名
     */
    private void loadIndicesFromExcel(FileType fileType, boolean filterMigrate) {
        List<String> indices = new ArrayList<>();
        String fileName = fileType.getFileName();
        try (InputStream is = MigrateConfig.class.getClassLoader().getResourceAsStream(fileName)) {
            if (is == null) {
                throw new RuntimeException("classpath 下找不到 " + fileName);
            }
            Workbook workbook = WorkbookFactory.create(is);
            Sheet sheet = workbook.getSheetAt(0);

            int skipCount = 0;
            for (int i = 1; i <= sheet.getLastRowNum(); i++) {
                Row row = sheet.getRow(i);
                if (row == null) continue;

                // 第一列：索引名
                String indexName = getCellStringValue(row.getCell(0));
                if (indexName == null || indexName.trim().isEmpty()) continue;

                // 如果不需要筛选处理方式，直接加入
                if (!filterMigrate) {
                    indices.add(indexName.trim());
                    continue;
                }

                // 第四列：处理方式（仅"迁移"才加入）
                String handleType = getCellStringValue(row.getCell(3));
                if (!"迁移".equals(handleType)) {
                    skipCount++;
                    continue;
                }

                indices.add(indexName.trim());
            }
            workbook.close();

            this.migrateIndices = indices;
            log.info("从 Excel [{}] 读取到 {} 个索引（跳过 {} 个非迁移项）",
                    fileName, indices.size(), skipCount);

        } catch (Exception e) {
            throw new RuntimeException("读取 Excel [" + fileName + "] 失败", e);
        }
    }

    /**
     * 获取单元格字符串值
     */
    private String getCellStringValue(Cell cell) {
        if (cell == null) return null;
        switch (cell.getCellType()) {
            case STRING:
                return cell.getStringCellValue().trim();
            case NUMERIC:
                return String.valueOf((long) cell.getNumericCellValue());
            case BOOLEAN:
                return String.valueOf(cell.getBooleanCellValue());
            case FORMULA:
                return cell.getStringCellValue().trim();
            default:
                return null;
        }
    }

    @SuppressWarnings("unchecked")
    private static void parseEsNode(Object raw, EsNode node) {
        if (raw == null) return;
        Map<String, Object> m = (Map<String, Object>) raw;
        if (m.get("hosts") != null) node.setHosts(m.get("hosts").toString());
        if (m.get("scheme") != null) node.setScheme(m.get("scheme").toString());
        if (m.get("username") != null) node.setUsername(m.get("username").toString());
        if (m.get("password") != null) node.setPassword(m.get("password").toString());
        if (m.get("connect-timeout") != null) node.setConnectTimeout(Integer.parseInt(m.get("connect-timeout").toString()));
        if (m.get("socket-timeout") != null) node.setSocketTimeout(Integer.parseInt(m.get("socket-timeout").toString()));
    }
}
