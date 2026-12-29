# 公益节点订阅合集（直接导入链接）

- Clash / Mihomo：https://raw.githubusercontent.com/n32kljnj/free-home-line/main/subscription/clash.yaml
- v2rayN / Shadowrocket 等（Base64）：https://raw.githubusercontent.com/n32kljnj/free-home-line/main/subscription/v2ray.txt
- 明文节点：https://raw.githubusercontent.com/n32kljnj/free-home-line/main/subscription/v2ray-plain.txt

复制上面任意一条链接，粘贴到客户端的订阅/配置 URL 即可导入。Clash 版内含 72 个 proxy-providers，会随源站自动更新；v2ray 版是 2026-12-29 的静态快照（14,506 条去重节点）。

---

# 公益节点订阅合集（2026-12-29）

从你给的 80 个公益站 / 仓库逐个抓取，并对提取到的每条疑似订阅链接做了实际请求验证后打包。

## 用哪个文件

- **Clash / Mihomo（Clash Verge Rev 等）**：导入 `clash-mihomo-providers.yaml`。它内含 72 个 proxy-providers，客户端每小时自动拉取更新，并自带自动测速 / 故障转移组。这是最推荐的用法，节点会随源站更新。
- **v2rayN / Shadowrocket / Streisand 等**：把 `subscriptions-v2ray.txt` 里的链接逐条添加为订阅；或直接导入合并好的 `v2ray-merged-base64.txt`（14506 条去重后节点，静态快照，不会自动更新）。
- `subscriptions-recommended.txt`：筛选后的推荐订阅 272 条（去重、剔除 14 天前的日期型链接、剔除超大节点池、每个来源限量）。
- `subscriptions-all.txt`：全部验证通过的订阅 991 条（含可能已过期的日期型链接）。
- `subscriptions-report.csv`：每条订阅的类型、节点数、来源，可自行筛选。

## 统计

- 来源：80 个
- 验证通过并去重后：991 条订阅（{'base64-nodes': 330, 'clash': 393, 'nodes': 265, 'singbox': 3}）
- 其中日期型且已过期（>14 天）：130 条，只保留在全量列表里
- 推荐列表：272 条；Clash providers：72 个
- 合并节点（去重 + 格式校验）：14506 条，协议分布 {'hy2': 93, 'hysteria2': 294, 'ss': 3059, 'trojan': 710, 'tuic': 276, 'vless': 6124, 'vmess': 3949, 'wireguard': 1}

## 注意

- 免费公益节点由陌生人运营，可能记录流量、随时失效。不要在上面登录银行、邮箱等敏感账号；重要用途请用自建或付费服务。
- “验证通过”只代表链接在 2026-12-29 能返回订阅内容，不代表每个节点都能连通。Clash 配置里已开 health-check，测速组会自动挑活的。
- 日期型订阅（如 .../20261229.txt）次日即过期，推荐列表里保留的是近 14 天内的；长期使用请优先用 providers 配置里无日期的链接。
- 个别来源（如 LalatinaHub/LatinaSub 是抓取工具本身、longyang1233/free-nodes-sub 当时被 GitHub 限流）未提取到订阅，见下方覆盖表。

## 来源覆盖

- https://freehiddifynext.github.io/free-nodes/ — 有效订阅 0 条，直接节点 0 条
- https://www.mlfenx.com/freenode/ — 有效订阅 8 条，直接节点 0 条
- https://openclash.cc/free-node/ — 有效订阅 0 条，直接节点 0 条
- https://freeclashverge.com/ — 有效订阅 0 条，直接节点 0 条
- https://github.com/crashgfw/free-airport-nodes — 有效订阅 0 条，直接节点 0 条
- https://www.freejichang.com/ — 有效订阅 0 条，直接节点 0 条
- https://www.freev2raynode.com/free-node-subscription/ — 有效订阅 0 条，直接节点 0 条
- https://clashnode.cc/free-node/ — 有效订阅 0 条，直接节点 0 条
- https://www.tang-seo.com/special/ssrjiedian — 有效订阅 0 条，直接节点 122 条
- https://www.85la.com/internet-access/free-network-nodes — 有效订阅 0 条，直接节点 0 条
- https://www.mibei77.com/ — 有效订阅 0 条，直接节点 0 条
- https://wanzhuanmi.com/ — 有效订阅 1 条，直接节点 0 条
- https://github.com/free-nodes/v2rayfree — 有效订阅 1 条，直接节点 18 条
- https://github.com/Pawdroid/Free-servers — 有效订阅 14 条，直接节点 300 条
- https://www.stairnode.com/daily/ — 有效订阅 0 条，直接节点 0 条
- https://clashgithub.github.io/free-nodes/ — 有效订阅 0 条，直接节点 0 条
- https://freenode.openrunner.net/tag/clash/ — 有效订阅 0 条，直接节点 0 条
- https://github.com/ermaozi/get_subscribe — 有效订阅 14 条，直接节点 385 条
- https://github.com/mfuu/FreeProxies — 有效订阅 1 条，直接节点 0 条
- https://github.com/peasoft/NoMoreWalls — 有效订阅 11 条，直接节点 330 条
- https://v2cross.com/1884.html — 有效订阅 4 条，直接节点 29 条
- https://www.butnono.com/daily-ssr-node.html — 有效订阅 1 条，直接节点 0 条
- https://clashnodev2ray.github.io/ — 有效订阅 2 条，直接节点 0 条
- https://nodefree.me/f/freenode — 有效订阅 30 条，直接节点 0 条
- https://github.com/Au1rxx/free-vpn-subscriptions — 有效订阅 14 条，直接节点 1 条
- https://github.com/morpheusadam/v2ray-config — 有效订阅 16 条，直接节点 10 条
- https://github.com/awesome-vpn/awesome-vpn — 有效订阅 2 条，直接节点 0 条
- https://github.com/mhmdxahmd/mafly — 有效订阅 0 条，直接节点 0 条
- https://github.com/F0rc3Run/F0rc3Run — 有效订阅 2 条，直接节点 456 条
- https://github.com/VPN-Subcription-Links/ClashX-V2Ray-TopFreeProxy — 有效订阅 95 条，直接节点 0 条
- https://github.com/danmaifu/mianfeijiedian — 有效订阅 25 条，直接节点 0 条
- https://github.com/Barabama/FreeNodes — 有效订阅 17 条，直接节点 13685 条
- https://github.com/LancelotRar/free-subs — 有效订阅 1 条，直接节点 0 条
- https://github.com/twj0/subseek — 有效订阅 11 条，直接节点 46943 条
- https://github.com/cxddgtb/dljdsjq — 有效订阅 18 条，直接节点 10343 条
- https://github.com/Leechuihui/FreeHarbor — 有效订阅 49 条，直接节点 46 条
- https://github.com/mehrdadmb2/V2ray_Sub — 有效订阅 1 条，直接节点 4 条
- https://github.com/Alirewa/V2ray-Configs — 有效订阅 4 条，直接节点 2000 条
- https://github.com/v2raynnodes/v2rayfree — 有效订阅 18 条，直接节点 625 条
- https://github.com/yafeisun/v2raynode — 有效订阅 33 条，直接节点 4333 条
- https://github.com/ishalumi/proxy-node-collector — 有效订阅 24 条，直接节点 5085 条
- https://github.com/oversizexl/FreeSubsCheck — 有效订阅 4 条，直接节点 466 条
- https://github.com/freenodess/freenodess — 有效订阅 7 条，直接节点 100 条
- https://github.com/such757/freeip — 有效订阅 138 条，直接节点 0 条
- https://github.com/chengaopan/AutoMergePublicNodes — 有效订阅 10 条，直接节点 320 条
- https://github.com/snakem982/proxypool — 有效订阅 2 条，直接节点 0 条
- https://github.com/kooker/FreeSubsCheck — 有效订阅 4 条，直接节点 548 条
- https://github.com/yy1588133/proxy-pool — 有效订阅 4 条，直接节点 0 条
- https://github.com/free-nodes/clashfree — 有效订阅 4 条，直接节点 0 条
- https://github.com/igareck/vpn-configs-for-russia — 有效订阅 44 条，直接节点 642 条
- https://github.com/barry-far/V2ray-Config — 有效订阅 34 条，直接节点 9923 条
- https://github.com/Leon406/SubCrawler — 有效订阅 15 条，直接节点 4 条
- https://github.com/shaoyouvip/free — 有效订阅 3 条，直接节点 0 条
- https://github.com/roosterkid/openproxylist — 有效订阅 3 条，直接节点 150 条
- https://github.com/sunmiao4458/free-proxy-airport — 有效订阅 1 条，直接节点 0 条
- https://github.com/kort0881/vpn-vless-configs-russia — 有效订阅 264 条，直接节点 960 条
- https://github.com/zhuhaiuk/free-nodes — 有效订阅 4 条，直接节点 0 条
- https://github.com/wenxig/alvin9999-sub — 有效订阅 1 条，直接节点 4 条
- https://github.com/xyfqzy/free-nodes — 有效订阅 6 条，直接节点 0 条
- https://github.com/SnapdragonLee/SystemProxy — 有效订阅 4 条，直接节点 0 条
- https://github.com/MahanKenway/Freedom-V2Ray — 有效订阅 10 条，直接节点 1598 条
- https://github.com/SoliSpirit/SolVPN — 有效订阅 19 条，直接节点 851 条
- https://github.com/haiwanai/free-nodes — 有效订阅 2 条，直接节点 0 条
- https://github.com/ProblemTheCode/SylphNet-public — 有效订阅 2 条，直接节点 1233 条
- https://github.com/lemonnova/free-clash-nodes — 有效订阅 6 条，直接节点 3 条
- https://github.com/chenzhihan1751-cyber/node-sub-zixf — 有效订阅 10 条，直接节点 1639 条
- https://github.com/LalatinaHub/LatinaSub — 有效订阅 0 条，直接节点 0 条
- https://github.com/nostalume/FreeNodes — 有效订阅 19 条，直接节点 191 条
- https://github.com/zueston/proxy-hub — 有效订阅 3 条，直接节点 794 条
- https://github.com/guo0914/Free-Node — 有效订阅 2 条，直接节点 0 条
- https://github.com/v2raydog-node/free-nodes — 有效订阅 4 条，直接节点 10 条
- https://github.com/q31r/Qode-free-v2ray-proxy — 有效订阅 6 条，直接节点 11724 条
- https://github.com/hamzawih0/zorVPN — 有效订阅 7 条，直接节点 0 条
- https://github.com/liuweicool77-maker/free-node-hub — 有效订阅 4 条，直接节点 0 条
- https://github.com/ma-1003/pony-nodes — 有效订阅 3 条，直接节点 79 条
- https://github.com/vincent20240707/free-v2ray-nodes — 有效订阅 26 条，直接节点 50 条
- https://github.com/shifeiquan520/shifeiquan3 — 有效订阅 2 条，直接节点 0 条
- https://github.com/longyang1233/free-nodes-sub — 有效订阅 0 条，直接节点 0 条
- https://github.com/liu0615j/free-nodes-daily — 有效订阅 1 条，直接节点 400 条
- https://github.com/yuluo688/clash-hot-countries — 有效订阅 3 条，直接节点 0 条


## 关于节点连通性

本合集只验证了订阅链接可达、节点格式合法，未做节点连通性测试（打包环境的网络存在透明代理拦截，TCP 探测结果不可信，故不提供所谓“存活”筛选）。请用客户端自带的测速 / health-check 筛选可用节点。
