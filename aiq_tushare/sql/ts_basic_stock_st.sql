CREATE TABLE IF NOT EXISTS `ts_basic_stock_st` (
  `ts_code` varchar(20) NOT NULL COMMENT '股票代码',
  `name` varchar(40) DEFAULT NULL COMMENT '股票名称',
  `trade_date` varchar(20) NOT NULL COMMENT '交易日期',
  `type` varchar(20) DEFAULT NULL COMMENT '类型',
  `type_name` varchar(128) DEFAULT NULL COMMENT '类型名称',
  UNIQUE KEY `uni_ts_code_trade_date` (`ts_code`, `trade_date`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='每日ST股票名单';
