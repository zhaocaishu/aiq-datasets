CREATE TABLE IF NOT EXISTS `ts_idx_index_member_all` (
  `l1_code` varchar(20) DEFAULT NULL COMMENT '申万一级行业代码',
  `l1_name` varchar(80) DEFAULT NULL COMMENT '申万一级行业名称',
  `l2_code` varchar(20) DEFAULT NULL COMMENT '申万二级行业代码',
  `l2_name` varchar(80) DEFAULT NULL COMMENT '申万二级行业名称',
  `l3_code` varchar(20) NOT NULL COMMENT '申万三级行业代码',
  `l3_name` varchar(80) DEFAULT NULL COMMENT '申万三级行业名称',
  `ts_code` varchar(20) NOT NULL COMMENT '股票代码',
  `name` varchar(80) DEFAULT NULL COMMENT '股票名称',
  `in_date` char(8) NOT NULL COMMENT '纳入日期',
  `out_date` char(8) DEFAULT NULL COMMENT '剔除日期',
  `is_new` char(1) NOT NULL COMMENT '是否最新，Y是，N否',
  PRIMARY KEY (`ts_code`, `l3_code`, `in_date`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='申万行业成分构成';
