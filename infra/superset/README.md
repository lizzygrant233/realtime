# Superset 接入 StarRocks

Docker Compose 会启动 Superset，并安装 `mysqlclient` 和 `pymysql`，用于通过 MySQL 协议连接 StarRocks。

登录信息：

```text
URL: http://localhost:8088
User: admin
Password: admin
```

数据库连接 URI：

```text
mysql+pymysql://root:@starrocks:9030/ecommerce_ads
```

看板建议：

- 实时 GMV 趋势
- 实时 PV/UV 趋势
- 渠道效果分析
- 地区交易排行
- 实时异常事件列表

图表 SQL 见 `dashboard-sql.md`。
