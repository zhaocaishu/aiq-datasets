CREATE TABLE IF NOT EXISTS `ts_quotation_stk_limit` (
  `ts_code` varchar(20) NOT NULL COMMENT '股票代码',
  `trade_date` varchar(20) NOT NULL COMMENT '交易日期',
  `pre_close` float DEFAULT NULL COMMENT '昨日收盘价',
  `up_limit` float DEFAULT NULL COMMENT '涨停价',
  `down_limit` float DEFAULT NULL COMMENT '跌停价',
  UNIQUE KEY `uni_ts_code_trade_date` (`ts_code`, `trade_date`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='每日涨跌停价格';
