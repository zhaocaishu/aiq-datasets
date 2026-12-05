CREATE TABLE IF NOT EXISTS `ts_basic_trade_cal` (
  `exchange` varchar(20) NOT NULL COMMENT '交易所 SSE上交所 SZSE深交所',
  `cal_date` varchar(20) NOT NULL COMMENT '日历日期',
  `is_open` varchar(10) NOT NULL COMMENT '是否交易 0休市 1交易',
  `pretrade_date` varchar(20) DEFAULT NULL COMMENT '上一个交易日',
  UNIQUE KEY `uni_exchange_cal_date` (`exchange`, `cal_date`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='交易日历';
