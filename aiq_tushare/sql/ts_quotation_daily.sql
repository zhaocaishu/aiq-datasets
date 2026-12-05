CREATE TABLE IF NOT EXISTS `ts_quotation_daily` (
  `ts_code` varchar(20) NOT NULL COMMENT '股票代码',
  `trade_date` varchar(20) NOT NULL COMMENT '交易日期',
  `open` float DEFAULT NULL COMMENT '开盘价',
  `close` float DEFAULT NULL COMMENT '收盘价',
  `high` float DEFAULT NULL COMMENT '最高价',
  `low` float DEFAULT NULL COMMENT '最低价',
  `pre_close` float DEFAULT NULL COMMENT '昨收价（前复权）',
  `change` float DEFAULT NULL COMMENT '涨跌额',
  `pct_chg` float DEFAULT NULL COMMENT '涨跌幅（未复权）',
  `vol` float DEFAULT NULL COMMENT '成交量（手）',
  `amount` float DEFAULT NULL COMMENT '成交额（千元）',
  UNIQUE KEY `uni_ts_code_trade_date` (`ts_code`, `trade_date`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='A股日线行情';
