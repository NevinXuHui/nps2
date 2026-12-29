# MySQL 与访问记录

## 存储范围

默认 `storage_driver=file` 兼容原有部署。设置为 `mysql` 后，客户端、隧道、域名转发、全局业务设置及原来持久化的流量/历史字段存入 MySQL。运行中的连接、锁和限速器仍在内存中，流量按原有保存周期写入。

`nps.conf`（或其他受支持的启动配置文件）继续管理监听端口、后台认证、证书路径和数据库连接的默认参数。Web 保存的连接配置单独存放在运行根目录 `conf/storage.json`。NPC 不需要配置数据库。普通 MySQL 模式只允许一个 NPS 实例写入。多节点部署需要使用专用集群库，配置各自唯一的 `cluster_node` 或 NPS_CLUSTER_NODE。集群模式共享业务配置，访问记录保存在各节点本地。

业务配置通过 `nps_objects` 保存 JSON 对象，按种类及 ID 建立主键；`nps_migrations` 记录迁移；`nps_access_logs` 保存访问记录，并对时间、客户端、隧道、域名、来源 IP、HTTP 状态建立索引。无需手工建表。

## 启用 MySQL

使用 MySQL 8.0+（已使用 MySQL 8.4 验证）。先创建独立数据库和账号，例如：

```sql
CREATE DATABASE nps CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
CREATE USER 'nps'@'127.0.0.1' IDENTIFIED BY '替换为数据库密码';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE ON nps.* TO 'nps'@'127.0.0.1';
```

配置示例：

```ini
storage_driver=mysql
mysql_dsn_env=NPS_MYSQL_DSN
access_log_enabled=true
access_log_retention_days=30
```

给启动 NPS 的进程设置环境变量（systemd 应通过权限为 0600 的 `EnvironmentFile` 提供）：

```sh
export NPS_MYSQL_DSN='nps:替换为数据库密码@tcp(127.0.0.1:3306)/nps?charset=utf8mb4'
```

支持 go-sql-driver/mysql DSN，包括其 TLS 参数。也可以在配置文件中填写 `mysql_dsn`，未通过 Web 保存时，同名环境变量有值则优先使用环境变量。请使用与实际 MySQL 连接来源匹配的账号授权。

连接失败、未知存储类型或初始化访问记录失败时启动终止，不回退到文件模式，以免使用错误配置。存储方式及连接参数更改需要重启。管理写入数据库失败时返回错误；当次内存更改可能已经生效，后续成功保存会重试持久化，不代表该次操作已经回滚。

## Web 配置数据库连接

管理员在后台“数据库连接”页面配置存储方式、地址、端口、库名、用户名、密码及 TLS。页面分别显示当前运行连接与已保存待生效配置，密码不会返回浏览器。密码留空保留现有密码；勾选“清空已保存的数据库密码”才会清空。

“测试连接”仅检查 MySQL 连通性，不建表、不导入数据、不改变配置。“保存配置”会先测试连接，通过后以 0600 权限原子保存到运行根目录 `conf/storage.json`。NPS 进程需要拥有该目录写权限。保存失败或连接失败保持原配置。

生效优先级：Web 保存的 `conf/storage.json` > 环境变量 DSN > 启动配置中的 DSN。Web 配置文件中的存储方式同样优先于 `storage_driver`。保存不会热切换现有连接池；重启 NPS 后生效，切换至另一个数据库或文件存储前应完成相应的数据迁移。删除 `conf/storage.json` 并重启可恢复环境变量/启动配置的选择。

自定义 Unix 套接字与自定义 TLS 配置暂不支持表单编辑，请继续通过服务端配置管理。普通用户无法访问配置查询、连接测试和保存接口。

接口：管理员认证下 `GET /api/v1/global/database`，`POST /api/v1/global/database/test`，`POST /api/v1/global/database/save`。POST 为表单字段 `driver`、`host`、`port`、`database`、`username`、`password`、`clear_password`、`tls`，TLS 取 `false` 或 `true`（验证服务端证书）。响应不包含 DSN 或密码。

## 从 JSON 显式迁移

本次功能开发不会修改已有部署，也不会自动导入本地数据。迁移时应先停止 NPS，备份原始配置目录和数据库，确保目标数据库尚未写入业务配置。保持服务停止，执行新版本二进制：

```sh
/path/to/new/nps migrate-mysql --conf_path=/path/to/nps-root
```

`/path/to/nps-root` 指运行根目录，包含 `conf/nps.conf` 和 `conf/clients.json`、`tasks.json`、`hosts.json`、`global.json`。命令采用与原文件存储一致的运行目录规则，传运行根目录可避免配置文件目录与数据目录混淆。DSN 由上述环境变量或配置提供；该命令不要求事先将 `storage_driver` 改为 `mysql`。

四类数据在同一个事务中导入；任一类失败会全部回滚。目标库已有业务数据或已完成导入时拒绝覆盖。原始文件保持不变，旧的分隔符格式须先转换为 JSON。缺失的源文件按空类别处理，因此必须确认迁移根目录正确。

导入成功后设置 `storage_driver=mysql` 并启动新版本 NPS，检查客户端、隧道、域名及全局业务设置。此后数据库为业务数据源，JSON 不再自动同步。回到文件模式只会加载原来的文件，切换前应处理数据库期间的新增修改，避免丢失。

## 查看访问记录

管理员登录后台后，在“访问记录”查看：

- 客户端/隧道/域名 ID，来源地址及 IP，监听地址和目标地址。
- 开始、结束、时长、进行中/结束/异常/重启中断状态，以及捕获到的错误。
- 访问者流入和流出字节数。
- HTTP 方法、域名、路径和状态码；HTTP 长连接上的每个请求分别记录。

支持按 ID、来源 IP、类型、状态、HTTP 状态码和开始时间范围筛选，以及目标/域名/路径/方法/错误文本搜索、分页和手动刷新。普通客户端用户没有全局访问记录权限。

API：`GET /api/v1/global/accesslogs`（相同后台管理员认证）。参数包括 `client_id`、`tunnel_id`、`host_id`、`source_ip`、`kind`、`state`、`status_code`、`from`、`until`、`search`、`offset`、`limit`；时间为 RFC3339，单页最大 200 条。兼容地址为 `/global/accesslogs/data`。

## 覆盖范围与计数

- TCP/混合代理、服务端中转的 secret 隧道记录连接生命周期；UDP 按来源会话统计，SOCKS5 UDP 按会话内的目标地址分别统计。
- 托管域名 HTTP/HTTPS 反向代理及 HTTP 正向代理记录 HTTP 请求。WebSocket 记录升级状态及升级后的传输字节。
- 纯 TCP 隧道中的 HTTP 不进行协议解析。HTTPS 直通、CONNECT、TLS 卸载后仍按原始字节转发的模式仅有连接信息，无法得到 HTTP 方法/路径/状态码。P2P 直接传输的数据不经过 NPS，服务端无法采集；经服务端 secret 回退的连接可记录。
- 连接计数为 NPS 观察到的访问端字节（包括协议握手）；UDP 为有效载荷大小。部分转发前已读取的数据，例如 TLS ClientHello、secret 链路探测、WebSocket 缓冲数据，不计入对应包装器的计数，不能用作精确计费。
- 普通 HTTP 计数为实际读取的请求正文和写出的响应正文，不含头部，未读取的正文不计入。HTTP 请求和底层连接属于不同统计层次，不应相加。
- 新访问记录不保存正文、Cookie、认证头，路径字段不含查询参数。路径和来源地址仍可能包含业务信息，按管理员权限保护。原有运行/调试日志属于独立日志机制。
- HTTP 请求从 User-Agent 解析访问者系统及浏览器/客户端版本，保存为 `visitor_os`、`visitor_browser`，不保存原始请求头。信息由访问者声明，可能伪造；Windows NT 10.0 标为 Windows 10/11，不能据此区分两者。历史记录、普通 TCP 和加密直通无这些信息时显示“未知”。

## 保留与故障行为

`access_log_enabled=false` 关闭新记录。文件模式在运行根目录的 `access-logs/` 保存 JSONL，每个文件 10 MB、最多 7 个备份，后台查询最近 10000 条且未超过保留天数的记录，文件轮转可能更早淘汰历史。MySQL 模式默认保留 30 天，每分钟分批删除超期的已结束记录。

开始和结束时写入记录，活跃计数通过当前进程内存展示。重启后未结束的记录标为“重启中断”，不虚构结束时间或最终流量。访问记录写入失败会记录运行日志并继续转发；记录不是无损审计系统。MySQL 写入同步执行且单次最多等待 3 秒，数据库性能会影响连接/请求延迟。请按实际请求量配置数据库容量并定期备份。

## 来源国家/地区

访问记录查询时使用现有 `geoip.dat` 在本地解析来源 IP，返回 `source_country`（中文名称）和 `source_country_code`（可用时为两位国家代码）。历史记录无需迁移；替换或更新 GeoIP 文件后，下次查询会刷新标记。回环地址显示“本机”，私有地址及共享地址段显示“内网”，链路本地地址单独标记。缺失、无效或未覆盖的数据显示“未知”，不影响日志查询。国家/地区是 GeoIP 数据判断，仅供参考，不代表访问者实际位置；解析不调用外部接口。

## 城市归属与失败记录

访问记录在本地查询 IP2Region IPv4/IPv6 城市库，返回 `source_region`、`source_city`，并保持 `source_country` 和 `source_country_code` 兼容。数据库与配置的 `geoip.dat` 同目录，文件名为 `ip2region_v4.xdb`、`ip2region_v6.xdb`。使用完整内存索引及最多 4096 个 IP 结果缓存，文件被替换或修改后，下一次查询自动失效缓存；缺失、损坏或未覆盖时回退到国家库。历史记录在读取时补充归属，不迁移原始日志，也不向外部定位接口发送访客 IP。

管理页 Geo 更新按钮和 `update-geo` 命令同时更新规则与城市库。城市库固定到官方仓库同一数据提交，验证 HTTPS、文件长度、Git blob 摘要及 XDB 指针范围，成功后原子替换。错误下载保留已有文件。IP2Region 项目： https://github.com/lionsoul2014/ip2region ，Apache-2.0。

`error` 表示该次转发发生错误，不表示日志功能失效。客户端离线、访问被拒绝等发生在转发前时，字节数可能为 0，耗时可能不足 1 毫秒；页面显示中文状态、失败原因及 `<1`。成功及进行中的连接保留实际累计字节，不改写为估算数值。

访问记录支持 client_remark 参数，按客户端当前备注进行不区分大小写的字面子串匹配（去除首尾空白）。与 client_id、状态、时间等条件取交集；没有匹配的备注返回空结果。已删除客户端没有当前备注，启用备注筛选时不会匹配；不传或只传空白则不按备注过滤。分页和总数均在筛选后计算。
