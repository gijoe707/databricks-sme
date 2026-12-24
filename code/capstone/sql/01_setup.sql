-- Run once per catalog. Replace kirana_dev with kirana_prod for the second environment.
CREATE CATALOG IF NOT EXISTS kirana_dev;
CREATE SCHEMA IF NOT EXISTS kirana_dev.bronze     COMMENT 'Raw data. Engineers only.';
CREATE SCHEMA IF NOT EXISTS kirana_dev.silver     COMMENT 'Clean data, one version of the truth.';
CREATE SCHEMA IF NOT EXISTS kirana_dev.gold       COMMENT 'Business tables and metrics.';
CREATE SCHEMA IF NOT EXISTS kirana_dev.governance COMMENT 'Functions, erasure requests, evaluation results.';
CREATE VOLUME IF NOT EXISTS kirana_dev.bronze.landing;
CREATE VOLUME IF NOT EXISTS kirana_dev.bronze.state;     -- checkpoints of milestone 1
