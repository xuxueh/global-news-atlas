# Global News Atlas

Global News Atlas 是一个面向全球新闻的交互式资讯地图。它从公开 RSS/Atom 源抓取标题和链接，按主题分类、合并相似报道，并在标题地点可确认时显示地图标记。项目适合作为多源数据采集、轻量后端、文本去重和前端可视化的完整作品集案例。

> 当前项目是本地原型。页面展示新闻标题、来源和原文链接，不转载文章正文或图片。

## 功能

- 聚合 `sources.json` 中配置的 28 个 RSS/Atom 源，覆盖中文、英文、西班牙文等来源；运行时可启停和管理订阅源。
- 统一归入 8 个主题：国际政治、冲突与安全、经济与产业、科技与 AI、气候与灾害、社会与健康、科学与文化、奇闻趣事。
- 使用标题分词相似度与 URL 去重合并多家报道，并保留来源覆盖信息。
- 根据标题中的中英文地名词典定位事件；无法确认位置的新闻仍保留在列表，不在地图上猜测坐标。
- 支持地图交互、区域和主题筛选、站内搜索、新闻详情、相关报道和时间线。
- 可选使用 DeepSeek API 对标题、摘要、主题和地点进行增强；未配置凭据时使用本地词典与规则。
- 磁盘快照与内存缓存、并发抓取、详情缓存、来源失败状态和手动刷新冷却，降低重复网络请求并保留上次可用数据。

## 架构

```mermaid
flowchart LR
  RSS[公开 RSS / Atom 源] --> Fetch[Python 并发抓取]
  Fetch --> Parse[解析、时间过滤、URL 去重]
  Parse --> Enrich[规则增强 / 可选 DeepSeek]
  Enrich --> Merge[标题相似度合并与主题分类]
  Merge --> Cache[内存缓存与 data/ 磁盘快照]
  Cache --> API[HTTP JSON API]
  API --> UI[index.html：搜索、筛选、详情]
  UI --> Globe[Globe.gl 交互地图]
```

## 技术栈

- 后端：Python 3.9+ 标准库（HTTP、线程池、RSS/Atom XML、JSON、缓存）。
- 前端：原生 HTML、CSS、JavaScript；Globe.gl / three-globe 由 unpkg 加载。
- 数据：公开 RSS/Atom、`sources.json`、`data/` 下的本地快照与增强缓存。
- 可选部署：Docker、Compose、Nginx；容器默认只映射到宿主机 `127.0.0.1:8000`。

## 本地启动

需要 Python 3.9 或更新版本，无需安装 Python 包。Windows 可直接运行项目内的 `启动全球资讯系统.ps1`；也可在项目目录运行：

```powershell
python server.py
```

然后打开 <http://127.0.0.1:8000>。首次启动会尝试抓取订阅源；网络不可用时会优先载入 `data/feed_cache.json` 中的最近快照（若存在）。

可选配置：复制 `.env.example` 为 `.env`，在启动前将变量载入当前 shell。`.env` 不应提交到仓库。也可直接设置系统环境变量：

```powershell
$env:DEEPSEEK_API_KEY = 'your-key'
python server.py
```

不提供 API key 也能运行。容器部署使用 `docker compose up --build`；需要持久化缓存时保留 Compose 中的 `./data:/data` 卷。外部部署前请自行配置反向代理和访问控制。

## 主要接口

- `GET /api/events`：返回聚合事件、来源状态、缓存状态和增强统计；`?refresh=1` 请求手动刷新。
- `POST /api/event-detail`：接收事件对象并返回详情、覆盖来源、时间线和相关事件。
- `GET /api/sources`：读取订阅源和主题分类。
- `POST /api/sources`：校验并保存订阅源配置。

## 实测数据

发布准备时在本机启动服务测量首页、事件接口、详情、搜索和源码文件保护。配置项可从源码直接核对；性能数字只记录本次请求实际耗时，不作为所有环境的承诺。

| 项目 | 结果 |
| --- | --- |
| 配置 RSS/Atom 源 | 28 个（`sources.json`） |
| 统一主题 | 8 个（后端 `THEMES`） |
| `/api/events` 延迟与事件数 | 49.39 ms；返回 537 条（本机缓存快照） |
| 详情接口延迟与缓存状态 | 34.60 ms；缓存命中 |

## 截图

### 主界面

![主界面：交互地球与热点新闻列表](docs/images/01-home.png)

### 多源新闻详情

![冲突与安全事件详情：发生了什么、为什么重要及两家来源的报道](docs/images/02-event-detail.png)

### 搜索结果

![站内搜索结果与地图联动](docs/images/03-search-results.png)

## 已知限制

- 地点识别依赖有限的内置词典和标题文本，无法识别的事件不会落到地图；区域坐标是参考点。
- 标题相似度合并和主题归类基于启发式规则，可能漏合并或误分类；“覆盖数”不代表独立事实核验。
- RSS 可用性、更新频率和内容规则由各发布方决定，来源可能变更或失效。
- 详情内容主要由标题和抓取元数据生成；没有配置 DeepSeek 时使用规则回退，不读取未抓取的文章正文。AI 生成结果可能不准确，应回到原文核实。
- 当前没有账号、数据库、跨设备同步或面向公网的身份认证。默认监听本机地址，不应未经访问控制直接暴露到公网。
- Globe.gl 依赖外部 CDN，离线环境中地图交互可能无法加载。

## 项目结构

```text
global-news-atlas/
├── server.py                 # HTTP API、抓取、合并、分类与缓存
├── index.html                # 单页前端和地图交互
├── sources.json              # 默认 RSS/Atom 配置
├── assets/earth-style.svg    # 地球纹理
├── data/                     # 运行时缓存与日志（忽略，不发布）
├── deploy/                   # Nginx 示例配置
├── Dockerfile
├── compose.yaml
├── .env.example
├── LICENSE
└── THIRD_PARTY_NOTICES.md
```

## 许可与来源归属

项目代码采用 MIT 许可，见 [LICENSE](LICENSE)。新闻标题、媒体名称和原文链接归各发布方所有；请遵循对应 RSS 订阅及转载规则。第三方资源说明见 [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)。
