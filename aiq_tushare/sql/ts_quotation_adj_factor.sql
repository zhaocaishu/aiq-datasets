CREATE TABLE IF NOT EXISTS `ts_quotation_adj_factor` (
  `ts_code` varchar(20) NOT NULL COMMENT '股票代码',
  `trade_date` varchar(20) NOT NULL COMMENT '交易日期',
  `adj_factor` float DEFAULT NULL COMMENT '复权因子',
  UNIQUE KEY `uni_ts_code_trade_date` (`ts_code`, `trade_date`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='复权因子';
