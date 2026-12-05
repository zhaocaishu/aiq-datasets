CREATE TABLE IF NOT EXISTS `ts_basic_stock_list` (
  `ts_code` varchar(20) NOT NULL COMMENT '股票代码',
  `symbol` varchar(20) NOT NULL COMMENT '股票序号',
  `name` varchar(40) NOT NULL COMMENT '股票名称',
  `area` varchar(20)  DEFAULT NULL COMMENT '地域',
  `industry` varchar(20) DEFAULT NULL COMMENT '所属行业',
  `fullname` varchar(256) DEFAULT NULL COMMENT '股票全称',
  `enname` varchar(256) DEFAULT NULL COMMENT '英文全称',
  `cnspell` varchar(40) DEFAULT NULL COMMENT '拼音缩写',
  `market` varchar(20) DEFAULT NULL COMMENT '市场类型（主板/创业板/科创板/CDR）',
  `exchange` varchar(20) DEFAULT NULL COMMENT '交易所代码',
  `curr_type` varchar(20) DEFAULT NULL COMMENT '交易货币',
  `list_status` varchar(10) DEFAULT NULL COMMENT '上市状态 L上市 D退市 P暂停上市',
  `list_date` varchar(20) DEFAULT NULL COMMENT '上市日期',
  `delist_date` varchar(20) DEFAULT NULL COMMENT '退市日期',
  `is_hs` varchar(10) DEFAULT NULL COMMENT '是否沪深港通标的，N否 H沪股通 S深股通',
  PRIMARY KEY (`ts_code`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='股票列表';
