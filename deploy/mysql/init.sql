-- ====================================================================
-- OneGate Database Initialization Script
-- High-concurrency AI Gateway & Real-time Token Billing Platform
-- ====================================================================

CREATE DATABASE IF NOT EXISTS `onegate` DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE `onegate`;

SET NAMES utf8mb4;
SET FOREIGN_KEY_CHECKS = 0;

-- --------------------------------------------------------------------
-- 1. 租户账户表 (ai_tenant_account)
-- 记录租户全局配额状态、初始额度对账基准与 RPM 限流阈值
-- --------------------------------------------------------------------
DROP TABLE IF EXISTS `ai_tenant_account`;
CREATE TABLE `ai_tenant_account` (
    `id` BIGINT NOT NULL AUTO_INCREMENT COMMENT '主键ID',
    `tenant_id` VARCHAR(64) NOT NULL COMMENT '租户唯一标识 (如 tenant_001)',
    `api_key` VARCHAR(128) NOT NULL COMMENT '访问密钥 (如 sk-onegate-xxx)',
    `init_quota` BIGINT NOT NULL DEFAULT 0 COMMENT '初始总配额 (Token数, 压测黄金对账基准)',
    `avail_quota` BIGINT NOT NULL DEFAULT 0 COMMENT '当前可用配额 (Token数)',
    `frozen_quota` BIGINT NOT NULL DEFAULT 0 COMMENT '当前冻结配额 (Token数)',
    `used_quota` BIGINT NOT NULL DEFAULT 0 COMMENT '累计已结算实耗配额 (Token数)',
    `rpm_limit` INT NOT NULL DEFAULT 60 COMMENT '每分钟最大请求数限制',
    `status` TINYINT NOT NULL DEFAULT 1 COMMENT '状态: 1-正常, 0-欠费封禁',
    `created_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    `updated_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    PRIMARY KEY (`id`),
    UNIQUE KEY `uk_tenant_id` (`tenant_id`),
    UNIQUE KEY `uk_api_key` (`api_key`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='租户账户表';

-- --------------------------------------------------------------------
-- 2. Token 唯一流水表 (ai_token_ledger)
-- 基于 uk_req_id 唯一索引实现极端并发与死信重试下的严格幂等
-- --------------------------------------------------------------------
DROP TABLE IF EXISTS `ai_token_ledger`;
CREATE TABLE `ai_token_ledger` (
    `id` BIGINT NOT NULL AUTO_INCREMENT COMMENT '主键ID',
    `req_id` VARCHAR(64) NOT NULL COMMENT '全局唯一请求ID (uk_req_id 幂等防重)',
    `tenant_id` VARCHAR(64) NOT NULL COMMENT '所属租户ID',
    `model_name` VARCHAR(64) NOT NULL COMMENT '请求模型名称 (如 deepseek-chat)',
    `channel_code` VARCHAR(64) DEFAULT NULL COMMENT '实际命中渠道编码',
    `frozen_tokens` INT NOT NULL DEFAULT 0 COMMENT '预冻结 Token 数 (F)',
    `actual_tokens` INT NOT NULL DEFAULT 0 COMMENT '实际消耗 Token 数 (A)',
    `refund_tokens` INT NOT NULL DEFAULT 0 COMMENT '多退差额 Token 数 (F - A)',
    `status` VARCHAR(32) NOT NULL COMMENT '状态: FROZEN / SETTLED / ROLLED_BACK',
    `created_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    `updated_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    PRIMARY KEY (`id`),
    UNIQUE KEY `uk_req_id` (`req_id`),
    KEY `idx_tenant_created` (`tenant_id`, `created_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='Token 唯一流水表';

-- --------------------------------------------------------------------
-- 3. 大模型渠道表 (ai_model_channel)
-- 支持多渠道平滑加权负载均衡、隔离与上游端点配置
-- --------------------------------------------------------------------
DROP TABLE IF EXISTS `ai_model_channel`;
CREATE TABLE `ai_model_channel` (
    `id` BIGINT NOT NULL AUTO_INCREMENT COMMENT '主键ID',
    `channel_code` VARCHAR(64) NOT NULL COMMENT '渠道编码 (如 deepseek_key_01)',
    `model_name` VARCHAR(64) NOT NULL COMMENT '支持模型名称',
    `base_url` VARCHAR(255) NOT NULL COMMENT '上游接口地址',
    `masked_key` VARCHAR(255) NOT NULL COMMENT '上游密钥',
    `weight` INT NOT NULL DEFAULT 10 COMMENT '负载均衡权重',
    `status` TINYINT NOT NULL DEFAULT 1 COMMENT '状态: 1-启用, 0-隔离',
    `created_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    `updated_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    PRIMARY KEY (`id`),
    UNIQUE KEY `uk_channel_code` (`channel_code`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='大模型渠道表';

-- --------------------------------------------------------------------
-- 4. 初始测试数据初始化
-- --------------------------------------------------------------------

-- (1) 初始测试租户：tenant_001 (sk-onegate-001) 与 tenant_test_001，10,000 Token 初始额度，60 RPM 限制
INSERT INTO `ai_tenant_account` (`tenant_id`, `api_key`, `init_quota`, `avail_quota`, `frozen_quota`, `used_quota`, `rpm_limit`, `status`)
VALUES 
('tenant_001', 'sk-onegate-001', 10000, 10000, 0, 0, 60, 1),
('tenant_test_001', 'sk-onegate-test-88888888', 10000, 10000, 0, 0, 60, 1),
('tenant_test_002', 'sk-onegate-test-99999999', 50000, 50000, 0, 0, 120, 1)
ON DUPLICATE KEY UPDATE 
    `avail_quota` = VALUES(`avail_quota`),
    `status` = VALUES(`status`);

-- (2) 预置渠道配置：Mock 压测渠道 (权重100) + DeepSeek 真实主备渠道 (各权重50) + Qwen 渠道 (权重50)
INSERT INTO `ai_model_channel` (`channel_code`, `model_name`, `base_url`, `masked_key`, `weight`, `status`)
VALUES 
('mock_ch1', 'deepseek-chat', 'http://127.0.0.1:8080/mock/llm/mock_ch1/v1/chat/completions', 'sk-mock-key-01', 100, 1),
('deepseek_ch1', 'deepseek-chat', 'https://api.deepseek.com', 'sk-deepseek-key-01', 50, 1),
('deepseek_ch2', 'deepseek-chat', 'https://api.deepseek.com', 'sk-deepseek-key-02', 50, 1),
('qwen_ch1', 'qwen-plus', 'https://dashscope.aliyuncs.com/compatible-mode/v1', 'sk-qwen-test-key', 50, 1)
ON DUPLICATE KEY UPDATE 
    `status` = VALUES(`status`),
    `weight` = VALUES(`weight`);

SET FOREIGN_KEY_CHECKS = 1;
