CREATE TABLE IF NOT EXISTS `ts_quotation_suspend_d` (
  `ts_code` varchar(20) NOT NULL COMMENT 'ts 代码',
  `trade_date` varchar(20) NOT NULL COMMENT '停复牌日期',
  `suspend_timing` varchar(40) NOT NULL DEFAULT '' COMMENT '日内停牌时间段',
  `suspend_type` varchar(20) NOT NULL COMMENT '停复牌类型：S-停牌，R-复牌',
  UNIQUE KEY `uni_suspend_event` (`ts_code`, `trade_date`, `suspend_type`, `suspend_timing`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='每日停复牌信息';
