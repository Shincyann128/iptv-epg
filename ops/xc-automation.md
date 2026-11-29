# 欧美 XC 备用与换源

每天 03:30 的 Hermes 备用库任务读取登记过的 XC 供应商频道目录。它记录供应商 ID、频道 ID、格式、账号到期日、分辨率和最近验播时间。连续通过两轮验播的条目才具备换源资格。

Oracle 的 iptv-xc-switch.timer 每 15 分钟运行一次。任务复核主订阅中与正式 M3U 完全对应的行。主源两次失败且候补在同一条 DMIT 路径解码通过时，任务提交一行更改，然后调用现有 Oracle 发布程序。导入和播放校验失败会从原 GitHub blob 恢复原行。GitHub 文件 SHA 用于并发校验，恢复操作保留其他行的并行更改。

换源范围为 Sports.m3u 的欧美体育、News.m3u 的欧美新闻，以及 International4K.m3u 的欧美 4K。4K 候补须达到 2160p。通过 CCS 鉴权订阅播放受保护的来源引用。

## 供应商配置

Oracle 使用 ~/.hermes/data/iptv_xc_providers.json。每个供应商记录 id、HTTPS base_url、groups、username_env 和 password_env。groups 对应英国体育、欧洲体育、北美体育、加拿大体育、美国体育补充、欧美新闻或欧美4K。供应商目录访问需要该账号授权。

Oracle 的变量值可以存放在同目录 iptv_xc_credentials.json 中，格式为变量名到字符串的 JSON 映射。CCS 使用 /opt/youtube-aptyt/data/secrets/xc-reference-providers.json，格式为 providers 到供应商 ID，再到 base_url、username、password 的 JSON 映射。私有配置和配对的引用签名密钥应为 0600。新写入正式文件的引用只有供应商 ID、频道 ID、格式及签名。

## 状态

- no_xc_accounts 表示待登记账号。
- no_verified_xc_candidates 表示待完成候补验播。
- switch_published 表示 GitHub 已提交并等待 CCS 导入。
- switch_verified 表示已经经 DMIT 取流复验通过。
- switch_rolled_back 表示已恢复原行。

可通过 journalctl -u iptv-xc-switch.service 查看状态。正式文件仍由原 Oracle 同步脚本发布，CCS 的三个目标源库沿用原刷新周期。
