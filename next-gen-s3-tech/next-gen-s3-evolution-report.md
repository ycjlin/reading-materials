# 下一世代 S3：技術演進與架構

**從放檔案的倉庫，到 AI 時代的資料平台；以及每一項技術的免費開源做法**

版本日期：2026/12/25｜對象：全 org｜另有兩頁 PDF 版

這份報告回答三個問題：

1. S3 二十年來怎麼演進？為什麼最近六年變得這麼快？
2. 下一世代的架構長什麼樣子？每一項技術怎麼運作？
3. 哪些可以用**完全免費的開源軟體**做到？怎麼接到我們現有的 MinIO + Trino + Iceberg？

這是一份技術介紹，不是採購或專案提案。現有的 MinIO 繼續當正本，不替換。把 metadata 獨立成資料庫由另一個專案進行，這裡不重複。

## 一頁摘要

> **S3 正在從「放檔案的倉庫」變成「資料平台」：看得懂表格、能搜尋向量、能當檔案系統用。這些能力幾乎都有免費開源的對應，而且大多數可以直接加在我們現有的系統上，不必換掉任何東西。**

**1. 三個世代。** 2006 年的 S3 是便宜耐用的物件倉庫；2020 年有了強一致性，撐起資料湖；2024 年起有了條件寫入、表格、向量與檔案介面，變成資料平台。（第 1 章）

**2. 四種工作負載在推動它。** 每分鐘寫入的湖倉表格、向量與 RAG、AI 訓練與推論、直接蓋在 S3 上的新軟體。共同點是讀寫的單位變小、次數變多、同時寫的人變多。（第 2 章）

**3. 架構有五個轉變。** 先比對再寫、同一個 API 底下分冷熱、儲存看得懂內容、維護工作搬進儲存、資料路徑變短。（第 3 章）

**4. 免費開源幾乎都有對應。**（第 4、5 章）

| 想要的能力 | AWS 的服務 | 免費開源的做法 | 在現有 MinIO 上 |
|---|---|---|---|
| 會自己維護的表格 | S3 Tables | Iceberg 加上 Trino 排程 | ✅ 現在就能做 |
| 熱資料加速 | Express One Zone | Trino 內建快取；有需要再加 AIStore 等 | ✅ 現在就能做 |
| 向量搜尋 | S3 Vectors | Lance、Milvus | ✅ 可以小規模試 |
| 用路徑開 S3 資料 | S3 Files | Mountpoint、JuiceFS | ✅ 可以小規模試 |
| 不經 CPU 的傳輸 | 各家發展中 | NIXL 等，還在實驗階段 | ❌ 先觀察 |

**5. 我們自己動手測，得到四個結果。**（第 5、6 章，單機測試，只看相對差距）

- **整理小檔最划算。** 模擬一天 1,440 次寫入後，查一個批號要 7.95 秒；合併小檔後 1.79 秒，再依批號排序是 0.27 秒。沒有換任何軟體。
- **檔案寫法影響很大。** 從 50 萬筆向量取 256 筆，同一套 MinIO，換個寫法就由 4.97 秒降到 0.48 秒。
- **向量搜尋可以直接放在 MinIO 上。** 用開源的 Lance，10 萬筆裡找最像的 10 筆，大約 14 毫秒。
- **「S3 相容」不等於全都相容。** 8 套開源 S3 裡有 7 套，遇到 AWS 新推出的函式會**回報成功，卻把資料清空或蓋掉**，包括我們使用的 MinIO 社群版。

**6. 現在就能做的四件事。**（第 9 章）

1. 在 MinIO 入口擋掉它不認得的新函式，重要的 bucket 開版本控制。
2. 每張 Iceberg 表排程合併與清理。
3. 打開 Trino 內建快取。
4. 升級 SDK 或引擎之前，先跑一次相容性測試。

## 怎麼讀這份報告

| 你是 | 建議先看 |
|---|---|
| **想快速了解** | 這一頁，加上第 1 章的時間軸 |
| **主管** | 這一頁、第 7 章參考架構、第 9 章行動順序 |
| **應用開發** | 第 4.1 節條件寫入、**第 6.1 節不要呼叫的函式**、第 7.5 節 |
| **資料工程** | 第 4.3 節表格維護、第 4.8 節檔案格式、第 6.2 節前後對照 |
| **AI／ML** | 第 4.4 節向量、第 4.9 節推論、第 6.3 節向量實測 |
| **平台與儲存** | 第 3 章、第 5 章相容性實測、第 8 章風險 |

名詞不熟的話，附錄 A 有白話說明。

**證據標記。** 每個數字後面都標示來源的性質，方便判斷可信度：

| 標記 | 意思 |
|---|---|
| [官方] | 專案或公司自己的文件、原始碼、工程文章 |
| [廠商] | 廠商的宣稱或廠商做的測試，數字要打折看 |
| [獨立] | 第三方、使用者或媒體訪談 |
| [學術] | 論文 |
| [新聞] | 新聞報導 |
| [實測] | 我們自己在一台虛擬機上測的，只適合比較相對差距 |
| [推估] | 我們的整理或推論 |

## 章節

| 章 | 內容 |
|---|---|
| 1 | S3 怎麼走到今天：二十年、三個世代 |
| 2 | 為什麼必須改變：四種新的工作負載 |
| 3 | 下一世代的架構：五個轉變 |
| 4 | 九項技術，逐項說明 |
| 5 | 免費開源方案地圖與 8 套軟體的相容性實測 |
| 6 | 我們自己動手測的結果 |
| 7 | 用在我們的環境：參考架構與六個情境 |
| 8 | 風險與常見誤解 |
| 9 | 現在、接下來、持續觀察 |
| 10 | 限制與還不知道的事 |
| 附錄 | A 名詞表、B 測試方法、C 來源清單 |

## 第 1 章　S3 怎麼走到今天：二十年、三個世代

### 本章重點

- 前十四年，S3 主要在「變大、變耐用、變便宜」；最近六年，它在改變「可以拿它做什麼」。
- 轉折點有兩個：2020 年的**強一致性**，和 2024 年的**條件寫入**。有了這兩塊地基，資料庫、表格格式與向量索引才能放心直接蓋在 S3 上面，少架一套協調服務。
- 不是每個新功能都會活下來。活得久的，都有開放標準或開源實作撐著。

### 1.1 一張時間軸

| 時間 | 發生什麼事 | 為什麼重要 |
|---|---|---|
| **2006/3** | S3 上線。當時約 1 PB、400 個節點、15 個機櫃，單一物件上限 5 GB（[AWS 二十週年文章](https://aws.amazon.com/blogs/aws/twenty-years-of-amazon-s3-and-building-whats-next)）[官方] | 定義了「用 HTTP 存放物件」這個介面，後來成為業界共同語言 |
| **2012 到 2018** | 封存儲存（Glacier，2012/11）、跨區複製（2015/3）、防刪鎖定與自動分層（2018/11）（[S3 文件異動紀錄](https://docs.aws.amazon.com/AmazonS3/latest/userguide/WhatsNew.md)）[官方] | 都在強化「更耐用、更便宜」，讀寫的方式沒有變 |
| **2020/12** | 所有讀寫改為**強一致性**，不加價、不變慢（[AWS](https://aws.amazon.com/about-aws/whats-new/2020/12/amazon-s3-now-delivers-strong-read-after-write-consistency-automatically-for-all-applications)）[官方] | 寫完立刻讀得到，不再需要另外的系統幫忙對帳 |
| **2023/11** | **Express One Zone**：單一可用區、個位數毫秒的高速儲存類別（[AWS](https://aws.amazon.com/about-aws/whats-new/2023/11/amazon-s3-express-one-zone-storage-class/)）[官方] | 同一個 API 底下，多了一個「速度優先」的選擇 |
| **2024/8 與 11** | **條件寫入**：先是「不存在才寫」，再來「沒被改過才寫」（[S3 文件異動紀錄](https://docs.aws.amazon.com/AmazonS3/latest/userguide/WhatsNew.md)）[官方] | 多個程式可以安全地同時更新，不必另外架鎖服務 |
| **2024/12** | **S3 Tables**：儲存本身就懂 Apache Iceberg 表格，自動合併小檔（[AWS](https://aws.amazon.com/about-aws/whats-new/2024/12/amazon-s3-tables-apache-iceberg-tables-analytics-workloads/)）[官方] | 維護工作從使用者搬進儲存 |
| **2025/12** | **S3 Vectors** 正式版：bucket 本身可以做相似度搜尋（[AWS](https://aws.amazon.com/blogs/aws/amazon-s3-vectors-now-generally-available-with-increased-scale-and-performance)）[官方] | 向量不一定要另外養一套資料庫 |
| **2025/12** | 單一物件上限由 5 TB 提高到 **50 TB**（[AWS](https://aws.amazon.com/about-aws/whats-new/2025/12/amazon-s3-maximum-object-size-50-tb)）[官方] | 大型影像、模擬輸出、訓練資料集不必再切檔 |
| **2026/4** | **S3 Files**：同一個 bucket 可以用 NFS 掛載（[AWS](https://aws.amazon.com/blogs/aws/launching-s3-files-making-s3-buckets-accessible-as-file-systems/)）[官方] | 檔案與物件兩個世界開始合併 |
| **2026/6** | **物件註記**（annotations）：每個物件可以附上最多 1 GB、可修改、可查詢的說明資料（[AWS](https://aws.amazon.com/about-aws/whats-new/2026/06/amazon-s3-annotations-business-context)）[官方] | 資料的「背景說明」跟著資料走，方便 AI 使用 |
| **2026/11** | **PutRows** 直接把一列一列的資料寫進表格（[AWS](https://aws.amazon.com/about-aws/whats-new/2026/11/amazon-s3-tables-direct-streaming-ingestion/)）；**GetPart** 讓檔案還沒傳完就可以開始讀（[AWS API 文件](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetPart.html)）[官方] | 資料更快能用：不必等檔案傳完，也不必自己先堆一批小檔 |

今天的 S3 存放超過 500 兆個物件，每秒處理超過 2 億個請求（[AWS 二十週年文章](https://aws.amazon.com/blogs/aws/twenty-years-of-amazon-s3-and-building-whats-next)）[官方]。

其他雲端也往同一個方向走。Google 在 2026 年 5 月推出不到 1 毫秒的 **Rapid Bucket**（[Google](https://cloud.google.com/blog/products/storage-data-transfer/cloud-storage-rapid-turbocharges-object-storage-for-ai-analytics)）[廠商]；Azure 在 2026 年 12 月介紹了預覽中的 **Turbo** 高速層與 RDMA 存取（[Azure](https://azure.microsoft.com/en-us/blog/azure-storage-innovations-built-to-evolve-for-ai-cloud-native-and-mission-critical-applications/)）[廠商]。這不是單一廠商的產品策略，是整個產業的方向。

### 1.2 三個世代

| | 第一代：物件倉庫 | 第二代：資料湖 | 第三代：資料平台 |
|---|---|---|---|
| **大約時間** | 2006 到 2019 | 2020 到 2023 | 2024 到現在 |
| **放什麼** | 備份、圖片、日誌 | 分析用的 Parquet、Iceberg 表 | 表格、向量、檔案、模型、AI 的中間資料 |
| **誰在讀寫** | 應用程式一次存取一個檔 | Trino、Spark 平行掃描 | 查詢引擎、GPU、AI agent、資料庫 |
| **一致性** | 覆寫後可能暫時讀到舊的 | 寫完立刻讀得到 | 再加上「沒人改過才寫」 |
| **速度** | 數十到數百毫秒就夠 | 重視總頻寬 | 重視單次延遲與小範圍讀取 |
| **誰負責維護** | 使用者 | 使用者寫排程合併小檔 | 儲存自己在背景做 |
| **儲存看得懂內容嗎** | 看不懂，全是位元組 | 看不懂，由引擎解讀 | 看得懂表格與向量 |

三代是疊加，不是取代。倉庫的耐用與便宜還在，只是上面多了能力。這個分法是我們自己的整理 [推估]，用意是方便溝通。

我們現有的 MinIO + Trino + Iceberg，正好站在第二代與第三代之間：資料湖已經成形，第三代的地基（強一致性、條件寫入）也已經有了。第 7 章會說明還可以往前走哪幾步。

### 1.3 也有功能退場

演進不是只有加法。AWS 自己就收掉或不再開放幾項（[S3 文件異動紀錄](https://docs.aws.amazon.com/AmazonS3/latest/userguide/WhatsNew.md)）[官方]：

| 功能 | 狀態 |
|---|---|
| **S3 Select**（在儲存端先過濾資料） | 2024/7/25 起不開放新客戶。Ceph 也在 2026 年 12 月的 21.2.1 版把它改成預設關閉（[Ceph 版本說明](https://github.com/ceph/ceph/blob/main/doc/releases/umbrella.rst)）[官方] |
| **S3 Object Lambda**（讀取時順便轉換內容） | 2025/11/7 起不開放新客戶 |
| **SOAP API** | 2026/11/12 正式停用 |

對照活下來的 Iceberg、條件寫入與 Parquet，差別很清楚：它們有公開規格，而且不只一家在做。**我們選技術時，也應該用同一個標準：有沒有開放規格、有沒有兩個以上的實作。** 這也是本報告以免費開源方案為主軸的原因。

## 第 2 章　為什麼 S3 必須改變：四種新的工作負載

### 本章重點

- S3 原本的強項是「大檔案、整個讀、一次一個人寫」。新的工作負載剛好相反：**小範圍、很多次、很多人同時寫**。
- 四種工作負載推動了這波改變：湖倉表格、向量與 RAG、AI 訓練與推論、以及把 S3 當成唯一磁碟的新軟體。
- 前三種，我們的環境現在就有，或很快會有 [推估]。

### 2.1 一張表看懂

| 工作負載 | 讀寫長什麼樣子 | 傳統 S3 卡在哪裡 | 下一世代怎麼解 |
|---|---|---|---|
| **湖倉表格**（Iceberg + Trino／Spark） | 每分鐘寫入一批小檔；查詢要開很多檔案 | 小檔越積越多，請求數暴增；維護要自己寫程式 | 自動合併小檔、表格原生支援、一次呼叫直接寫入資料列 |
| **向量與 RAG** | 從幾百萬筆向量裡找最像的十筆，每次只讀一小塊 | 為了 4 KB 要讀出一大塊；沒有索引 | 向量索引放進儲存、為隨機讀取設計的檔案格式 |
| **AI 訓練與推論** | 幾十台 GPU 同時拉模型；推論要在毫秒內取回算過的中間結果 | 單一請求延遲高；資料經過 CPU 與 TCP 多次複製 | 單區高速層、平行範圍讀取、RDMA 與 GPU 直通 |
| **以 S3 為唯一磁碟的軟體** | 資料庫、訊息佇列、監控系統把狀態直接寫進 S3 | 沒有「先比對再寫」，就得另外架一套協調服務 | 強一致性加上條件寫入 |

### 2.2 湖倉表格：問題不在大，在碎

Iceberg 讓 S3 上的一堆檔案變成可以交易的表。代價是：**每寫一次就多一批檔案，加上好幾個 metadata 檔。** AWS 做過一個對照：同樣 3 TB 的 TPC-DS 資料，存成 1 MB 小檔時，發出的請求是合併後的 8.5 倍；合併成 512 MB 之後，八個查詢的總時間由 672 秒降到 297 秒，快 2.26 倍（[AWS Storage Blog](https://aws.amazon.com/blogs/storage/how-amazon-s3-tables-use-compaction-to-improve-query-performance-by-up-to-3-times)）[廠商]。

S3 的工程主管 Andy Warfield 在訪談裡說明做 S3 Tables 的動機：客戶都在自己寫合併程式、自己養脆弱的 catalog（[dbt 訪談](https://roundup.getdbt.com/p/how-amazon-s3-works-w-andy-warfield)，2025/7）[官方]。也就是說，**這是大家都會遇到的維護工作，不是哪一家做得不好。**

我們在 MinIO + Trino 上重做了一次類似的實驗，結果在第 6.2 節。

### 2.3 向量與 RAG：每次只要一點點

一筆 768 維的向量約 3 KB。搜尋時，系統只需要其中幾百到幾千筆，散落在很大的檔案裡。

傳統的 S3 與檔案格式都不是為這件事設計的。我們之前在單機上量過：從一個 8 MiB 物件裡讀 4 KiB，MinIO 要從磁碟讀出 751 KB 才能驗證並回傳 [實測]。這是保護資料完整性的正常設計，但對「只要一點點」的工作負載很吃虧。

解法有兩個方向，第 4 章會分別說明：把索引做進儲存（S3 Vectors），或是換一種適合隨機讀取的檔案格式（Lance、調過的 Parquet）。

### 2.4 AI 訓練與推論：GPU 不能等

- **載入模型。** 用開源的 Model Streamer 從 SeaweedFS（S3 介面）載入 641 GiB 的 DeepSeek-R1，花 41 秒；同一台機器用 vLLM 預設方式從本機 NVMe 載入，要 123 秒（[Model Streamer 官方測試](https://github.com/run-ai/runai-model-streamer/blob/master/docs/src/benchmarks.md)）[廠商]。讀取的方法對了，S3 可以比本機磁碟還快。
- **KV cache。** 大型語言模型處理長文件時，會產生可重複使用的中間結果。Dell 量的是「等到第一個字出現」的時間：23.5 萬個 token 的長文，從物件儲存取回中間結果只要 0.84 秒，重算要 11.2 秒；但只有 4 千個 token 時，取回要 113 到 129 毫秒，重算只要 91 毫秒，反而比較慢（[Dell](https://www.dell.com/en-us/blog/kv-cache-offload-to-object-storage-gpu-direct-and-upstream/)，2026/8）[廠商]。
- **訓練資料。** 不是每次都卡在儲存。2026 年 11 月的一篇論文量了多種訓練管線，結論是瓶頸都不在儲存，而在影像解碼（[arXiv 2611.37532](https://arxiv.org/abs/2611.37532)）[學術]。所以先量再換。

### 2.5 把 S3 當成唯一磁碟的新軟體

越來越多基礎軟體不再自己管理磁碟，直接把資料放進 S3。日誌與監控類走得最早，近兩年訊息佇列與資料庫也跟上了：

| 類別 | 免費開源的例子 | 做法 |
|---|---|---|
| **訊息佇列** | Apache Kafka 社群在 2026/3/2 通過 KIP-1150「Diskless Topics」的方向，細部設計還在討論（[Aiven](https://aiven.io/blog/kip-1150-accepted-and-the-road-ahead)）[廠商]；[AutoMQ](https://github.com/AutoMQ/automq)（Apache-2.0）已經可用，另有付費版 [官方] | 訊息直接寫進物件儲存，節點不再綁磁碟 |
| **嵌入式資料庫** | [SlateDB](https://github.com/slatedb/slatedb)（Apache-2.0）[官方] | 把 RocksDB 這類引擎的資料檔放到 S3，支援 MinIO |
| **日誌、追蹤、監控** | [Grafana Loki](https://github.com/grafana/loki/blob/main/docs/sources/get-started/architecture.md)、[Tempo](https://github.com/grafana/tempo)、[Thanos](https://github.com/thanos-io/thanos)[官方] | 索引與資料都放在單一物件儲存 |
| **向量資料庫** | Milvus、LanceDB（第 4.4 節） | 運算節點沒有狀態，資料都在 S3 |

The New Stack 把這類系統稱為「Object Store Apps」，說這是雲端原生最新的一種架構。文章引用 Docker 技術長的說法：有了條件寫入，就有了「a concurrency primitive you can really build things on top of」（[The New Stack](https://thenewstack.io/object-store-apps-cloud-natives-freshest-architecture/)，2025/2）[獨立]。

**這對我們的意義：** 物件儲存的品質（一致性、條件寫入、延遲）會直接決定上層軟體能不能用、快不快。儲存不再只是「放東西的地方」。

## 第 3 章　下一世代的架構：五個轉變

### 本章重點

- S3 的介面看起來沒變，底下的分工已經重新安排。
- 五個轉變：**先比對再寫、冷熱分層、看得懂內容、自己維護、資料路徑變短。**
- 三大雲端做法不同、方向一致。免費開源的世界每一項都有對應，但沒有任何一套軟體全部做齊。

### 3.1 先看基本結構：一個 S3 請求走過哪裡

不論是 AWS 還是開源軟體，物件儲存都可以拆成四層：

```text
   app / Trino / Python / GPU
              |  GET, PUT over HTTP
              v
   [1] front end       who are you? are you allowed?
              |
              v
   [2] index           where are the bytes of this object?
              |
              v
   [3] storage nodes   objects cut into shards on many disks

   [4] background      repair, checksum audit, cleanup, rebalancing
```

- **第 1 層 前端**：驗身分、分流。可以無限加機器。
- **第 2 層 索引**：物件名稱對應到實際位置。小物件多的時候，這一層最忙。
- **第 3 層 儲存節點**：資料切片加上 erasure coding（把資料切成幾份再加上備援份，壞幾顆磁碟都算得回來）。
- **第 4 層 背景工作**：巡檢、修復、清理。使用者看不到，但耐用度靠它。

AWS 說每個區域的端點背後約有 200 個微服務，其中很大一部分在負責耐用度，稽核程式會持續檢查每一個位元組（[Pragmatic Engineer 訪談 S3 主管](https://newsletter.pragmaticengineer.com/p/how-aws-s3-is-built?r=217yeg)，2026/1）[獨立]。

有一個物理限制一直沒變：**一顆傳統硬碟每秒只能找大約 120 次位置，和 2006 年差不多**（[Andy Warfield](https://www.allthingsdistributed.com/2023/07/building-and-operating-a-pretty-big-storage-system.html)，2023/7）[官方]。硬碟容量一直變大，隨機讀取的次數卻沒有跟上。所以「很多次、每次一點點」的工作負載，一定要靠快閃、快取或更好的資料排列來解，換一套軟體並不會改變硬碟的物理特性。

### 3.2 五個轉變

| | 以前 | 下一世代 | 帶來什麼 |
|---|---|---|---|
| **一、寫入規則** | 最後一個寫的贏 | 先比對，條件成立才寫 | 多個程式可以安全合作 |
| **二、分層** | 同一種速度 | 同一個 API，底下有熱層與耐久層 | 熱資料快，正本安全 |
| **三、語意** | 只看得到位元組 | 看得懂表格、向量、檔案、註記 | 少養好幾套系統 |
| **四、維護** | 使用者自己寫排程 | 儲存在背景合併、建索引、清理 | 查詢不會越用越慢 |
| **五、資料路徑** | HTTP 一來一回，經過 CPU | 平行範圍讀取、長連線、RDMA、直達 GPU | 延遲與 CPU 負擔下降 |

**轉變一：先比對再寫。** 這是最不起眼、影響最大的一項。它的動作很簡單：

```text
   writer A                      S3                      writer B
   read  v5  <------------------  |  ------------------>  read  v5
   PUT if version is still v5 ->  |                        (working)
                              OK, now v6
                                  |  <- PUT if version is still v5
                                  |     412 Precondition Failed
                                  |  -------------------> read v6, try again
```

有了這個動作，「誰拿到鎖」「誰是領導節點」「這次提交有沒有衝突」都可以直接用 S3 解決。Delta 與 Lance 的多人同時寫入，還有第 2.5 節那些資料庫，靠的都是它。Iceberg 用的是同樣的原理，只是比對的動作由 catalog 負責。

**轉變二：同一個 API，冷熱分層。** 把資料分散到不同機房，每次寫入就要多等一段來回的時間。高速層常見的做法是只放在一個機房、只用快閃，換來更低的延遲，代價是那個機房出事資料就沒了。所以它適合放「正本在別處」的資料。

**轉變三：儲存看得懂內容。** 以前表格、向量、檔案各有一套系統，資料要複製好幾份。現在的方向是資料只存一份，用不同的介面去看它：同一個 bucket 既是物件、也是表、也是可搜尋的索引、也是掛載的目錄。

**轉變四：維護工作搬進儲存。** 儲存最清楚哪些檔案碎了、哪些舊版本沒人用。讓它在背景處理，使用者就不用每個團隊各寫一套合併程式。

**轉變五：縮短資料路徑。** Google 的做法很有代表性：開檔時做一次身分驗證與位置查詢，之後用一條長連線直接向磁碟節點讀寫，不必每次重來（[Google](https://cloud.google.com/blog/products/storage-data-transfer/how-the-colossus-stateful-protocol-benefits-rapid-storage)，2025/4）[官方]。再往下一步是 RDMA，讓網路卡直接把資料放進記憶體或 GPU，跳過 CPU。

### 3.3 三大雲端怎麼做

| | AWS | Google Cloud | Azure |
|---|---|---|---|
| **高速層** | S3 Express One Zone：單一可用區，每個 bucket 每秒最多 200 萬次讀取（[AWS](https://aws.amazon.com/blogs/aws/up-to-85-price-reductions-for-amazon-s3-express-one-zone)）[官方] | Rapid Bucket：不到 1 毫秒，每秒最多 2,000 萬次請求（[Google](https://cloud.google.com/blog/products/storage-data-transfer/cloud-storage-rapid-turbocharges-object-storage-for-ai-analytics)）[廠商] | Turbo：帳號、端點與 API 都不變，熱資料放 SSD。預覽中（[Azure](https://azure.microsoft.com/en-us/blog/azure-storage-innovations-built-to-evolve-for-ai-cloud-native-and-mission-critical-applications/)）[廠商] |
| **縮短資料路徑** | 用戶端把大檔拆成許多範圍平行傳輸（[AWS](https://aws.amazon.com/about-aws/whats-new/2025/12/amazon-s3-maximum-object-size-50-tb)）[官方] | 一次驗證、長連線、直接向磁碟節點讀寫（[Google](https://cloud.google.com/blog/products/storage-data-transfer/how-the-colossus-stateful-protocol-benefits-rapid-storage)）[官方] | Blob over RDMA，預覽中；內部測試 CPU 用量最多少 95%（同上 Azure 文章）[廠商] |

**高速層三家都有，縮短資料路徑三家都在做。** 把表格、向量、檔案、註記一項一項做進儲存本身，則是 AWS 走得最前面；Google 與 Azure 有沒有對等的功能，本報告沒有逐項比較。

### 3.4 免費開源的物件儲存，有七種蓋法

選開源軟體之前，先看它的骨架。骨架決定了它擅長什麼、做不到什麼：

| 蓋法 | 代表 | 怎麼運作 | 擅長 | 天生的限制 |
|---|---|---|---|---|
| **雜湊分散** | MinIO、RustFS | 用物件名稱算出放哪一組磁碟，沒有中央資料庫（[MinIO 設計文件](https://github.com/minio/minio/blob/master/docs/distributed/DESIGN.md)）[官方] | 結構簡單、大檔頻寬、條件寫入 | 每個小物件都要在好幾顆磁碟各寫一份 |
| **統一底座加閘道** | Ceph | 用 CRUSH 演算法算出位置，用戶端直接找磁碟節點；S3 閘道疊在上面（[Ceph](https://github.com/ceph/ceph/blob/main/doc/rados/operations/crush-map.rst)）[官方] | 規模最大、區塊與檔案也能提供 | 元件多，維運門檻高 |
| **小檔併大檔** | SeaweedFS | 小檔集中寫進大型 volume，記憶體裡每筆只留 16 位元組索引，讀一次磁碟就拿到（[SeaweedFS](https://github.com/seaweedfs/seaweedfs)）[官方] | 大量小檔、功能最齊 | 近一年的程式有 84% 出自兩位作者（我們統計）[推估] |
| **高速快取層** | AIStore | 放在既有物件儲存前面，第一次讀取時拉進 NVMe，正本留在後端（[AIStore](https://github.com/NVIDIA/aistore/blob/main/docs/overview.md)）[官方] | AI 訓練的大量讀取 | 不能當唯一正本；條件寫入在原生 bucket 會被忽略 |
| **檔案系統前的閘道** | VersityGW | 本身不存狀態，把 S3 請求翻譯成檔案操作（[VersityGW](https://github.com/versity/versitygw)）[官方] | 同一份資料同時用檔案與 S3 存取 | 耐用度與擴充性看底下的檔案系統 |
| **檔案系統加 metadata 引擎** | JuiceFS、CubeFS | 目錄與檔名放在專用的 metadata 服務，資料切塊存放（[JuiceFS](https://github.com/juicedata/juicefs)、[CubeFS](https://github.com/cubefs/cubefs)）[官方] | 完整的檔案介面 | S3 介面是附加功能；JuiceFS 的檔案在 bucket 裡看不到原貌 |
| **去中心、最終一致** | Garage | 節點之間沒有共識機制（[Garage](https://github.com/deuxfleurs-org/garage/blob/main-v2/doc/book/reference-manual/known-issues.md)）[官方] | 小規模、多地點 | 條件寫入與物件鎖定「結構上不可能」 |

**怎麼用這張表：** 先問工作負載需要什麼，再看骨架撐不撐得住。要用 Delta、Lance 讓多人同時寫入，就不能選沒有條件寫入的骨架；要放正本，就不能選快取型的骨架。第 5 章有逐項實測。

## 第 4 章　九項技術，逐項說明

### 本章重點

- 每一項都用同一個格式：一句話、為什麼需要、怎麼運作、免費開源怎麼做、在我們的環境怎麼用、要注意什麼。
- 如果只看三項，看 **4.1 條件寫入**（地基）、**4.3 表格維護**（現在就能改善）、**4.8 檔案格式**（效果最大、不必換系統）。

| 節 | 技術 | 免費開源成熟度 | 在現有 MinIO 上 |
|---|---|---|---|
| 4.1 | 強一致性與條件寫入 | 可以用 | ✅ 已具備 |
| 4.2 | 高速層 | 可以用 | ✅ Trino 內建快取；獨立高速層要加軟體 |
| 4.3 | 表格（S3 Tables 的對應） | 可以用 | ✅ 用排程就能做到主要效果 |
| 4.4 | 向量（S3 Vectors 的對應） | 可以試 | ✅ Lance、Milvus 可直接用 MinIO |
| 4.5 | 檔案介面（S3 Files 的對應） | 可以用，看需求選 | ⚠️ 唯讀掛載容易，完整檔案系統要另外架 |
| 4.6 | 大物件與新的寫入方式 | 部分可用 | ⚠️ 大物件可以；**新 API 不要打** |
| 4.7 | RDMA 與 GPU 直通 | 實驗階段 | ❌ 社群版沒有 |
| 4.8 | 檔案格式 | 可以用 | ✅ 不必改儲存 |
| 4.9 | AI 推論：模型載入與 KV cache | 模型載入可以用；KV cache 可以試 | ✅ 模型載入；KV cache 看情境 |

### 4.1 強一致性與條件寫入

**一句話：** 寫完立刻讀得到；而且可以告訴 S3「只有沒人改過，才讓我寫」。

**為什麼需要。** 2020 年以前，覆寫一個物件之後，短時間內可能讀到舊版。做資料湖的人得另外架一套資料庫來對帳。強一致性解決了「讀」的問題，條件寫入解決了「多人同時寫」的問題。（Iceberg 是例外：它一直由 catalog 負責判斷誰的提交有效，所以現有的 Trino + Iceberg 不靠這個功能運作。）

**怎麼運作。** 只是在一般的 PUT 請求加一個標頭：

| 標頭 | 意思 | 常見用途 |
|---|---|---|
| `If-None-Match: *` | 這個名稱還不存在，才准寫 | 搶鎖、只寫一次的提交紀錄 |
| `If-Match: "<etag>"` | 內容還是我剛才讀到的那一版，才准寫 | 更新指標、計數、設定檔 |

條件不成立時，S3 回 `412 Precondition Failed`，程式重讀一次再試。AWS 在 2024/8 推出第一種、2024/11 推出第二種（[S3 文件異動紀錄](https://docs.aws.amazon.com/AmazonS3/latest/userguide/WhatsNew.md)）[官方]。

**免費開源怎麼做。** 我們讓 32 個程式同時搶著建立同一個物件，重複 30 輪，看是不是每一輪都剛好一個人成功 [實測]：

| 結果 | 軟體 |
|---|---|
| ✅ 每一輪都剛好一個成功 | MinIO 社群版、RustFS、SeaweedFS、VersityGW、Ceph |
| ❌ 標頭被忽略，大家都「成功」，最後一個蓋掉其他人 | Garage、JuiceFS 閘道、AIStore 原生 bucket |

第二列不會報錯，所以特別危險。Garage 的文件直接說明這件事「structurally impossible」（[Garage](https://github.com/deuxfleurs-org/garage/blob/main-v2/doc/book/reference-manual/known-issues.md)）[官方]。

**生態系已經依賴它。** Delta Lake 4.5（2026/12）把 `If-None-Match` 設成 S3 的預設提交方式，多個 Spark 同時寫入不再需要 DynamoDB（[Delta 文件](https://github.com/delta-io/delta/blob/master/docs/src/content/docs/delta-storage.mdx)）[官方]。Lance 也要求儲存必須支援它，否則會「silently losing acknowledged data」（[Lance 文件](https://github.com/lance-format/lance/blob/main/docs/src/guide/object_store.md)）[官方]。

**在我們的環境。** MinIO 社群版（以封存前最後的版本測試）的 PUT 與分段上傳都正確支援 [實測]。我們線上的版本如果比較舊，要先用附錄 B 的程式確認一次。可以拿來做：排程工作的互斥鎖、模型或資料集的「目前版本」指標、多個程式共用的小型登記檔。

**要注意。**

- MinIO 社群版的**刪除**與**複製**會忽略條件（第 5.2 節）。不要用「條件刪除」當保護。
- 這是協調用的工具，不是高速計數器。16 個程式搶著更新同一個物件，完成 400 次更新要 5 到 24 秒，視軟體而定 [實測]。

### 4.2 高速層：熱資料離運算近一點

**一句話：** 常用的資料多放一份在快閃上，API 不變，正本留在原處。

**為什麼需要。** 跨機房分散存放很安全，但每個請求都要多等。AI 與互動查詢願意用「掉了可以重建」換取速度。

**怎麼運作。** AWS 與 Google 的做法是單一機房、全快閃，並減少每次請求的驗證步驟；Azure 則是在同一個帳號裡，把熱資料自動放到 SSD。AWS 宣稱比標準 S3 快 10 倍、個位數毫秒（[AWS](https://aws.amazon.com/about-aws/whats-new/2023/11/amazon-s3-express-one-zone-storage-class/)）[官方]。

**免費開源怎麼做。** 分成兩條路，**先走第一條**：

| | 快取在運算端 | 獨立的高速層 |
|---|---|---|
| **做法** | 查詢引擎自己把讀過的資料留在本機 SSD | 另外架一套全快閃的 S3 服務 |
| **代表** | Trino 內建快取（底層是 Alluxio 函式庫）、DuckDB 的快取 | AIStore、VersityGW 加 NVMe 檔案系統、SeaweedFS |
| **要不要新系統** | 不用，改設定 | 要 |
| **誰受益** | 只有那一個引擎 | 所有讀 S3 的程式，包含 Python、訓練、向量搜尋 |

**效果，用我們自己的數字說** [實測]：從 50 萬筆向量裡取 256 筆，

- **Trino**：調好格式加上內建快取是 0.34 秒；調好格式放在 AIStore 是 0.35 秒。**兩者一樣，所以只有 Trino 在讀的表，不需要獨立高速層。**
- **Python 直接讀**（DataFusion）：調好格式放在 MinIO 是 0.14 秒，放在 AIStore 是 0.05 秒。改成一筆向量一個物件，再用 AIStore 的批次介面一次取回，是 0.02 秒。

**在我們的環境。** 先開 Trino 快取（`fs.cache.enabled=true`）。獨立高速層是「有多種程式反覆隨機讀取同一批資料，而且量過發現儲存才是瓶頸」時才需要的第二步。

**要注意。** Trino 官方提醒，如果儲存本來就很快，快取的好處會很小（[Trino 文件](https://trino.io/docs/current/object-storage/file-system-cache.html)）[官方]。任何快取都要先決定「正本變了，快取什麼時候知道」。

### 4.3 表格：讓儲存自己照顧 Iceberg

**一句話：** S3 Tables 等於「Iceberg 表格，加上 catalog，加上自動維護」，三件事包成一項服務。

**為什麼需要。** Iceberg 表每寫一次就多一些小檔與舊版本。沒人整理，查詢會越來越慢，空間越用越多。

**怎麼運作。** 它的結構很單純，每張表記住「目前是哪一份 metadata」，其餘都是標準的 Iceberg 檔案：

```text
 table bucket
   +-- namespace
         +-- table  =  pointer to current metadata + Iceberg files + maintenance settings

 Spark, PyIceberg, other engines
      |   Iceberg REST endpoint, or the s3tables API
      v
 commit       "point to metadata v7", sent with a version token
              someone was faster  ->  409 Conflict, re-read and retry
 background   compaction | snapshot expiry | unreferenced file removal
```

- **介面是開放標準。** 它提供 Iceberg REST 端點，所以引擎不必為 AWS 寫專用程式（[AWS 文件](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-integrating-open-source.html)）[官方]。
- **提交的原理和第 4.1 節一樣。** 更新指標時要帶上版本代碼，和別人的寫入衝突就回 409，可以重試（[AWS API 文件](https://docs.aws.amazon.com/AmazonS3/latest/API/API_s3Buckets_UpdateTableMetadataLocation.html)）[官方]。

維護方面，S3 Tables 預設在背景做兩類工作（[AWS 文件](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-maintenance.html)）[官方]：

| 工作 | AWS 的預設 | Iceberg 對應的動作 |
|---|---|---|
| **合併小檔** | 目標 512 MB，可設 64 到 512 MB；表有設定排序就順便排序 | `optimize`、`rewrite_data_files` |
| **清理舊版本與沒人用的檔案** | 保留 120 小時、至少 1 個版本 | `expire_snapshots`、`remove_orphan_files` |

2026 年 11 月新增的 **PutRows** 更進一步：程式直接送一列一列的 JSON 或 Avro，S3 自己寫成 Parquet 並合併，大約一分鐘後就查得到（[AWS](https://aws.amazon.com/about-aws/whats-new/2026/11/amazon-s3-tables-direct-streaming-ingestion/)）[官方]。

**免費開源怎麼做。** 把三件事拆開來看，每一件都有成熟的選擇：

| 功能 | 免費開源的選擇 |
|---|---|
| **表格格式** | Apache Iceberg（我們已經在用） |
| **Catalog** | [Apache Polaris](https://github.com/apache/polaris)（2026 年升為 Apache 頂級專案）、[Lakekeeper](https://github.com/lakekeeper/lakekeeper)、[Nessie](https://github.com/projectnessie/nessie/blob/main/site/docs/guides/iceberg-rest.md)、[Gravitino](https://github.com/apache/gravitino/blob/main/docs/iceberg-rest-service.md)[官方] |
| **自動維護** | Trino 或 Spark 的內建程序加上排程；[Apache Amoro](https://github.com/apache/amoro)（孵化中）持續自動合併；Gravitino 的維護服務還是 alpha（[文件](https://github.com/apache/gravitino/blob/main/docs/table-maintenance-service/optimizer.md)）[官方] |
| **三件事都做進儲存** | [SeaweedFS](https://github.com/seaweedfs/seaweedfs/wiki/Iceberg-Table-Maintenance)：API 與自動維護都有，**維護預設關閉**；[RustFS](https://github.com/rustfs/rustfs/blob/1.1.0/docs/architecture/s3-tables-support-matrix.md)：標示為 Preview [官方] |

有一個陷阱：**Lakekeeper 的免費版只清 metadata 檔**，合併小檔、過期快照、清孤兒檔都是付費版功能（[Lakekeeper 文件](https://github.com/lakekeeper/lakekeeper/blob/main/docs/docs/table-maintenance.md)）[官方]。

**在我們的環境。** 不必換儲存，在 Trino 排程幾個指令就有 S3 Tables 的主要效果。我們實際做了一次（第 6.2 節）：模擬一天 1,440 次寫入之後，查一個批號要 7.95 秒；合併小檔後 1.79 秒，再加上依批號排序是 0.27 秒 [實測]。

```sql
-- 每小時：合併小檔，再整理 manifest
ALTER TABLE t EXECUTE optimize(file_size_threshold => '100MB');
ALTER TABLE t EXECUTE optimize_manifests;
-- 每天：清掉舊版本（Trino 預設下限是 7 天）
ALTER TABLE t EXECUTE expire_snapshots(retention_threshold => '7d');
-- 每週：清掉沒有任何版本指到的檔案
ALTER TABLE t EXECUTE remove_orphan_files(retention_threshold => '7d');
```

**要注意。**

1. **一張表只交給一套工具維護。** ClickHouse 在 2026 年 9、10 月連續修正了兩個會刪掉仍在使用的檔案的錯誤（[ClickHouse 異動紀錄](https://github.com/ClickHouse/ClickHouse/blob/master/CHANGELOG.md)）[官方]。多套工具同時清理，風險會放大。
2. **清孤兒檔的時間不要設太短。** Iceberg 官方警告，短於最長的寫入時間會損壞表格（[Iceberg 文件](https://github.com/apache/iceberg/blob/main/docs/docs/maintenance.md)）[官方]。
3. **調過寫法的 embedding 表，不要用 Trino 的 `optimize` 重寫。** 重寫之後頁面索引就不見了（第 4.8 節）。
4. **S3 Tables 自己也有限制。** 表上只要有任何一個 tag 或 branch，整張表的快照清理就會停住。REST 端點不支援 view，也不支援用查詢結果直接建表（CTAS）；`metadata.json` 超過 50 MB 的表會被拒絕（同上兩份 AWS 文件）[官方]。舊版本不清，這個檔案就會一直變大。

### 4.4 向量：bucket 本身就能搜尋

**一句話：** 把「找最像的十筆」這件事，從專用資料庫搬到物件儲存上。

**為什麼需要。** 影像、文件、機台訊號都可以轉成向量（embedding），用距離表示相似程度。數量很快就到幾百萬、幾億筆。全部放在記憶體的向量資料庫很快，但是規模一大就很吃資源；而大部分向量平常沒有人查。

**怎麼運作。** S3 Vectors 事先在背景把相近的向量分成許多「鄰里」，查詢時只從 S3 載入最近的幾個鄰里來比對（[Pragmatic Engineer 訪談](https://newsletter.pragmaticengineer.com/p/how-aws-s3-is-built?r=217yeg)）[獨立]：

```text
   write:  new vector  ->  added to the nearest neighborhood(s)
   query:  question vector
             -> pick the nearest few neighborhoods     (small, cached)
             -> load only those from S3                (a few reads)
             -> compare, return top 10
```

**資料怎麼組織。** 一個 vector bucket 裡有多個索引，每個索引固定一種維度與一種距離算法。每筆向量有一個名稱、一串數字，以及可以拿來過濾的欄位，例如批號或站點。寫入是強一致的，寫完立刻查得到；整理索引的工作由 S3 在背景自動完成（[AWS 文件](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-vectors.html)）[官方]。

| S3 Vectors 的規格 | 數字 |
|---|---|
| 單一索引 | 20 億筆向量 |
| 維度 | 1 到 4,096 |
| 一次最多回傳 | 10,000 筆 |
| 寫入 | 每個索引每秒 2,500 筆 |
| 延遲 | 常查的約 100 毫秒，少查的 1 秒以內 |
| 混合搜尋 | 2026/11 起支援關鍵字（BM25）加向量 |

來源：[規格頁](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-vectors-limitations.html)、[正式版公告](https://aws.amazon.com/blogs/aws/amazon-s3-vectors-now-generally-available-with-increased-scale-and-performance)、[混合搜尋公告](https://aws.amazon.com/about-aws/whats-new/2026/11/s3-vectors-hybrid-search) [官方]。

AWS 自己的定位是**儲存層**：量大、不常查的放這裡，需要高頻率、低延遲的部分再搬到 OpenSearch（同上公告）[官方]。它沒有打算取代所有向量資料庫。

**免費開源怎麼做。** 有兩條路，差別在「索引由誰管」：

| | 用函式庫或服務，資料放在現有 S3 | 儲存軟體本身提供 S3 Vectors API |
|---|---|---|
| **代表** | [Lance / LanceDB](https://github.com/lance-format/lance)、[Milvus 3.0](https://milvus.io/blog/announcing-milvus-3-lake-native-vector-search-and-a-more-powerful-retrieval-engine.md)（都是 Apache-2.0）[官方] | [SeaweedFS](https://github.com/seaweedfs/seaweedfs/wiki/S3-Vector-Bucket-Performance)、[RustFS 1.1](https://github.com/rustfs/rustfs/blob/1.1.0/docs/architecture/s3-vectors-support-matrix.md)；[Ceph](https://github.com/ceph/ceph/blob/main/doc/radosgw/s3vectors.rst) 已合併、等 v22 [官方] |
| **能不能用現有 MinIO** | ✅ 可以 | ❌ 要用那一套儲存 |
| **成熟度** | 可以用 | 很新：SeaweedFS 從 2026/11 的 4.52 版、RustFS 從 2026/12 的 1.1.0 版開始 |
| **特色** | Lance 不需要伺服器；Milvus 3.0 可以直接對既有的 Iceberg、Parquet、Lance 檔建索引，唯讀 | 程式用 AWS SDK 就能呼叫，跟雲端寫法一樣 |

**我們的實測**（10 萬筆、768 維，單機）[實測]，完整說明在第 6.3 節：

| 做法 | 找前 10 名（中位數） |
|---|--:|
| **Lance**，資料放 MinIO，有索引 | 14 毫秒 |
| **SeaweedFS** 內建的 S3 Vectors，有索引 | 51 毫秒 |
| **RustFS** 內建的 S3 Vectors，有索引 | 162 毫秒 |
| **Trino** 用 SQL 直接算距離，資料放 MinIO，沒有索引 | 1,090 毫秒 |

**在我們的環境。** 依數量選：

| 向量數量 | 建議 | 理由 |
|---|---|---|
| **幾十萬筆以內** | Trino 直接算距離，或用 Python 載入記憶體 | 不必加任何系統 |
| **幾百萬到一億筆** | Lance 檔案放在現有 MinIO | 不需要伺服器，查詢時才讀 |
| **更多，而且很多人同時查** | Milvus 3.0，資料一樣放 MinIO | 有權限、有叢集、有混合搜尋 |

界線是概略估計，實際要看延遲要求與查詢頻率 [推估]。

**要注意。**

- 免費版的索引維護通常**預設關閉**，沒打開就是每次全部掃一遍。SeaweedFS 要另外啟動維護程式；RustFS 要設定後重新啟動。
- 召回率要用自己的資料量。SeaweedFS 官方測試在有群聚的資料上是 1.0，在完全隨機的資料上只有 0.13 到 0.56（同上 SeaweedFS 文件）[官方]。
- **向量不是匿名資料。** 研究顯示可以從向量反推出原文或影像（[EMNLP 2023](https://aclanthology.org/2023.emnlp-main.765)、[ICML 2025](https://arxiv.org/html/2509.11724v1)）[學術]。機密等級要和原始資料一樣。

### 4.5 檔案介面：同一份資料，用路徑也能開

**一句話：** 讓只會讀檔案路徑的程式，也能直接用 bucket 裡的資料。

**為什麼需要。** 很多工程軟體、訓練程式、腳本只認得 `/data/xxx`。過去的做法是先從 S3 複製到檔案伺服器，於是同一份資料有兩份，還要自己對帳。

**怎麼運作。** AWS 的 S3 Files 在 bucket 前面放一層檔案服務（底層是 EFS），用 NFS 掛載。常用的小檔約 1 毫秒，大檔循序讀取直接由 S3 供應。兩邊的同步**不是即時的**：從檔案端寫入，幾分鐘內出現在 S3；從 S3 端寫入，幾秒到一分鐘以上才在檔案端看到（[AWS](https://aws.amazon.com/blogs/aws/launching-s3-files-making-s3-buckets-accessible-as-file-systems/)）[官方]。

**免費開源怎麼做。** 先分清楚要哪一種：

| 需求 | 選擇 | 要知道的事 |
|---|---|---|
| **唯讀，或只寫新檔** | [Mountpoint for S3](https://github.com/awslabs/mountpoint-s3)（Apache-2.0，AWS 開發） | 讀大檔很快。不能改既有檔案、不能改目錄名稱。可以指到其他 S3，但官方不保證支援 [官方] |
| **完整的檔案系統，資料放 S3** | [JuiceFS 社群版](https://github.com/juicedata/juicefs)（Apache-2.0） | 檔案切成 4 MiB 區塊存放，**bucket 裡看不到原本的檔案，也讀不到既有的物件**；要另外準備一套 metadata 資料庫 [官方] |
| **自己就是檔案系統，也提供 S3** | [CubeFS](https://github.com/cubefs/cubefs)（Apache-2.0，CNCF 畢業專案） | 自己管磁碟，是一套新的儲存，不是現有 MinIO 的外掛 [官方] |
| **同一份檔案，兩種介面** | [VersityGW](https://github.com/versity/versitygw)（Apache-2.0） | 把既有的檔案系統用 S3 開放出去，方向和上面相反 [官方] |

[ZeroFS](https://github.com/Barre/ZeroFS) 也能把 S3 變成完整檔案系統，但授權是 AGPL 加商業授權，採用前要先確認公司政策 [官方]。

**在我們的環境。** 需求如果只是「讓程式用路徑讀 MinIO 裡的資料」，先試 Mountpoint。需要多人同時改檔案，才評估 JuiceFS。

**要注意。** 資料庫、版本控制的工作目錄、大量小檔隨機改寫，不適合放在這類檔案介面上。物件儲存的檔案介面是「方便」，不是「等於本機磁碟」。

### 4.6 更大的物件、更快的寫入方式

**一句話：** 上限變大、還沒傳完就能讀、可以附加與改名、可以加註記。但是，**這一區的新 API 是目前最大的地雷。**

| 新能力 | 做什麼 | AWS 的範圍 | 免費開源現況 [實測] |
|---|---|---|---|
| **50 TB 物件** | 上限由 5 TB 提高 10 倍 | 所有儲存類別 | MinIO 社群版最後版本上限是 50 TiB |
| **GetPart** | 檔案還在上傳，就能讀已經傳好的部分 | 一般 bucket，2026/11/29 之後開始的上傳 | SeaweedFS、VersityGW 可以；其他不行 |
| **附加寫入** | 在物件尾端繼續寫 | Express One Zone | 沒有一套正確支援；MinIO 與 RustFS 會明確拒絕 |
| **RenameObject** | 不複製、直接改名 | Express One Zone | 只有 SeaweedFS 正確 |
| **物件註記** | 每個物件可附最多 1 GB 的說明資料 | 一般 bucket | 沒有一套支援 |

來源：[50 TB](https://aws.amazon.com/about-aws/whats-new/2025/12/amazon-s3-maximum-object-size-50-tb)、[GetPart](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetPart.html)、[Express One Zone 的附加寫入](https://aws.amazon.com/blogs/aws/up-to-85-price-reductions-for-amazon-s3-express-one-zone)、[RenameObject](https://aws.amazon.com/about-aws/whats-new/2025/06/amazon-s3-express-one-zone-atomic-renaming-objects-api)、[物件註記](https://aws.amazon.com/about-aws/whats-new/2026/06/amazon-s3-annotations-business-context)、[MinIO 社群版限制表](https://github.com/minio/minio/blob/7aac2a2c5b7c882e68c1ce017d8256be2feea27f/docs/minio-limits.md) [官方]。

**為什麼說是地雷。** 開發者把 AWS SDK 升級之後，這些新函式就出現在自動完成清單裡。對著不認得它們的伺服器呼叫，有些會回 `200 OK`，但實際上**把物件清空，或用註記內容蓋掉原本的資料**。我們使用的 MinIO 社群版也是如此。實測與防護方法在第 6.1 節，**這是本報告最希望每位開發者記得的一件事。**

**在我們的環境。**

- 大物件可以直接用。上傳大檔請用分段上傳，並讓用戶端自動平行處理。
- 想做「物件註記」，現在就用 Iceberg 表：一列一個物件，欄位放物件名稱、版本、批號、說明。可以用 Trino 查，也不怕被蓋掉。
- 想做「串流寫入表格」，用 Flink 或 Kafka Connect 的 Iceberg 寫入元件，再加上第 4.3 節的定時合併。

### 4.7 RDMA 與 GPU 直通：少繞幾圈

**一句話：** 讓儲存的資料直接進到記憶體或 GPU，不必經過 CPU 一層一層複製。

**為什麼需要。** 網路到 400 Gb/s 之後，光是處理 TCP 與複製資料就會吃掉大量 CPU。GPU 很貴，等資料的每一秒都是浪費。

**怎麼運作。** 控制訊息還是走一般的 S3 請求，真正的資料改用 RDMA：由網路卡直接寫進目的地的記憶體。

**現在到哪裡了：**

| 誰 | 進度 |
|---|---|
| **標準** | SNIA 的 Accelerated Object I/O 工作小組正在訂共通規格，2026/4 的簡報還在早期階段（[SNIA](https://www.snia.org/sites/default/files/2026-04/SNIA-SDCAI26-Goldschmidt-Mether-Update-Accelerated-Object-Storage_0.pdf)）[獨立] |
| **NVIDIA** | cuObject 在 2026/9/30 正式推出（[NVIDIA](https://developer.nvidia.com/blog/expanding-ai-storage-access-with-nvidia-cuobject-and-the-nvidia-scada-server-sdk)）[廠商]。函式庫**不是開源** |
| **Azure** | Blob over RDMA 預覽中，內部測試最多快 6 倍、CPU 少 95%（[Azure](https://azure.microsoft.com/en-us/blog/azure-storage-innovations-built-to-evolve-for-ai-cloud-native-and-mission-critical-applications/)）[廠商] |
| **開源伺服器** | RustFS 與 VersityGW 有開放的 RDMA 傳輸，但都不在預設版本裡，也沒有公布效能（[RustFS](https://github.com/rustfs/rustfs/blob/main/docs/operations/nixl-s3-over-rdma.md)、[VersityGW](https://github.com/versity/versitygw/wiki/S3-RDMA)）；Ceph 的在 v22 開發版，標示為實驗性（[Ceph](https://docs.ceph.com/en/latest/radosgw/s3rdma/)）[官方] |
| **開源用戶端** | NIXL（NVIDIA 主導，開源）可以用一般 TCP 或 RDMA 連 S3 端點（[NIXL](https://docs.nvidia.com/nixl/user-guide/backend-selection/obj.md)）[官方] |

**在我們的環境。** MinIO 社群版沒有這個功能。**現在列為持續觀察，不要為它買設備。** 等到標準定案、有兩套以上的開源實作，再評估。

**要注意。** 只有在網路或 CPU 已經是瓶頸時，RDMA 才有感。大部分的工作負載，先把小檔合併、把讀取範圍縮小，效果更大。

### 4.8 檔案格式：效果最大、又不必換系統的一項

**一句話：** 資料在檔案裡怎麼排，決定了要讀多少；同一個 S3，速度可以差十倍。

**為什麼需要。** 儲存再快，如果程式每次都要把整個檔案讀回來，還是慢。

**怎麼運作。** Parquet 檔案內部像一本書：檔案是書，row group 是章，page 是頁。頁面索引（page index）就是目錄。沒有目錄，要找一句話就得讀完一整章。

**我們的實測。** 從 50 萬筆向量裡取 256 筆，儲存都是同一套 MinIO [實測]：

| 檔案怎麼寫 | Trino 查詢時間 | Python 讀取時間 |
|---|---|---|
| 預設寫法 | 4.97 秒 | 1.08 秒 |
| 調過的寫法（依 ID 排序、每 16 筆一頁、有頁面索引、向量欄位不存統計值） | **0.48 秒** | **0.14 秒** |

這個改善**不需要換儲存，也不需要新系統**，只是寫檔時多給幾個參數，再用 PyIceberg 的 `add_files` 登記到 Iceberg 表：

```python
import pyarrow.parquet as pq
pq.write_table(table, path,        # table 先依 id 排好序
    row_group_size=50_000,
    max_rows_per_page=16,          # 每 16 筆一頁
    write_page_index=True,         # 寫出頁面索引，預設是關的
    write_statistics=["id"],       # 只替 id 存統計值；向量欄位不要，否則索引會變得很大
    use_dictionary=False, compression="NONE")
```

三個條件缺一不可：

1. **檔案由會寫頁面索引的工具產生。** Trino 自己寫出來的檔案沒有頁面索引（[Trino issue 9359](https://github.com/trinodb/trino/issues/9359)）[官方]，所以寫好之後也不要用 Trino 的 `optimize` 重寫。
2. **向量欄位不存統計值。** 否則索引本身就大到拖慢查詢。
3. **Trino 升到 484 版（2026/10）以上。** 從這一版起，查詢 Iceberg 表才會用到頁面索引（[版本說明](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/release/release-484.md)）[官方]。

**新的檔案格式也在崛起：**

| 格式 | 定位 | 免費開源 | 現況 |
|---|---|---|---|
| **Parquet** | 分析的共同語言，所有引擎都支援 | Apache | 繼續當預設。新版加入更多編碼與索引 |
| **Lance** | 為隨機讀取、向量、影像設計，自帶向量索引 | Apache-2.0 | AI 訓練與向量搜尋已經可用。單筆隨機讀取比 Parquet 快約兩個數量級（[Merced 整理](https://amdatalakehouse.substack.com/p/the-file-format-renaissance-parquet)，2026/7）[獨立] |
| **Vortex** | 可擴充的下一代欄式格式，Linux 基金會專案 | Apache-2.0 | 檔案格式已宣告穩定；Iceberg 整合還標示 coming soon（[Vortex](https://github.com/vortex-data/vortex)）[官方] |

**Iceberg 本身也在演進：**

- **v3 已經是正式規格**：新的刪除方式（deletion vector）、半結構化欄位（variant）、逐列追蹤（row lineage）。Trino 目前把 v3 標示為實驗性（[Trino 文件](https://trino.io/docs/current/connector/iceberg.html)）[官方]。
- **v4 還在提案**：目標是把一次提交從至少四次讀寫降到一次，讓每秒提交變得可行。現在一般建議提交間隔不要短於兩分鐘。舊的讀取程式讀不懂 v4（[InfoQ](https://infoq.com/news/2026/11/iceberg-v4-metadata/)，2026/11）[新聞]。

**在我們的環境。** 分析表繼續用 Parquet + Iceberg v2。會被 AI 程式反覆隨機讀取的表（embedding、特徵），調整寫法。需要向量搜尋的，試 Lance。

### 4.9 AI 推論：模型載入與 KV cache

**一句話：** S3 是模型的家，也可以是 AI 的「短期記憶」，但兩者要的速度不一樣。

**模型載入，現在就能用。** 幾十 GB 到幾百 GB 的模型，用能平行讀取的載入程式直接從 S3 讀進 GPU。開源的選擇是 [Model Streamer](https://github.com/run-ai/runai-model-streamer/blob/master/README.md)（Apache-2.0），可以搭配 vLLM 使用 [官方]。它的官方測試用的就是 SeaweedFS 這類開源 S3。好處是推論節點不必先把模型複製到本機。

**KV cache，看情境。** 模型讀過的長文，中間結果可以存下來重用。存放的順序是 GPU 記憶體、CPU 記憶體、本機 NVMe，最後才是 S3：

| 事實 | 來源 |
|---|---|
| vLLM 內建這個分層，可以直接接 S3 相容儲存 | [vLLM](https://vllm.ai/blog/2026-09-10-tiered-kv-offloading)，2026/9 [官方] |
| 長文才划算。4 千個 token 時，從物件儲存取回比重算還慢；23.5 萬個 token 時快 13 倍 | [Dell](https://www.dell.com/en-us/blog/kv-cache-offload-to-object-storage-gpu-direct-and-upstream/)，2026/8 [廠商] |
| 一般的 S3 太慢。讀一個 2.25 MB 的區塊，本機 NVMe 約 1.4 毫秒，未特別調校的 Ceph S3 約 98 毫秒 | [Red Hat](https://developers.redhat.com/articles/2026/11/02/benchmarking-tiered-kv-cache-offloading-h100-gpus-openshift-ai-3-5)，2026/11 [廠商] |
| DeepSeek 為此專門建了約 100 PiB 的快閃叢集，命中率 95% 以上，用的不是 S3 | [3FS 論文](https://github.com/deepseek-ai/3FS/blob/vnext/docs/3fs_paper.pdf)，2026/12 [官方] |

**在我們的環境。** 模型權重放現有 MinIO，用平行載入。KV cache 等到我們自己大量服務長文件的 LLM 時再評估，而且要先有高速層。

**要注意。** 這個領域的軟體很新，資安更新要跟緊。例如 LMCache 在 2026/10 修補了一個 CVSS 9.8 的漏洞，未經驗證的一則訊息就能執行程式（[LMCache](https://blog.lmcache.ai/en/2026/10/20/lmcache-v0-5-6-release/)）[官方]。

## 第 5 章　免費開源方案地圖

### 本章重點

- AWS 的每一項新能力，幾乎都找得到免費開源的對應，而且**大多數可以直接用在現有的 MinIO + Trino + Iceberg 上**。
- 「S3 相容」不是一個是非題。我們把 8 套免費開源的 S3 逐項測過，**沒有兩套的結果完全一樣**。
- 很多專案是「核心免費、關鍵功能付費」。採用前要先查清楚哪些功能只在付費版。
- 公開案例的共同點是組合，不是單選：一套耐用的底層，再依需要往上加。

### 5.1 一張對照表

| 你想要的能力 | AWS 的服務 | 免費開源的做法 | 現有 MinIO 能不能用 | 成熟度 |
|---|---|---|---|---|
| 多人安全寫入 | 條件寫入 | MinIO 社群版、Ceph、SeaweedFS、RustFS、VersityGW 都內建 | ✅ 能 | 可以用 |
| 熱資料加速 | Express One Zone | Trino 內建快取；獨立高速層：AIStore、VersityGW + NVMe、SeaweedFS | ✅ 快取能；高速層另外架 | 可以用 |
| 會自己維護的表格 | S3 Tables | Iceberg + catalog + 排程；或 Amoro；或 SeaweedFS 內建 | ✅ 能 | 可以用 |
| 不養資料庫的向量搜尋 | S3 Vectors | Lance、Milvus 3.0；或 SeaweedFS、RustFS 內建 | ✅ Lance、Milvus 能 | 可以試 |
| 用路徑開 S3 資料 | S3 Files | Mountpoint（唯讀為主）、JuiceFS（完整檔案系統） | ✅ Mountpoint 能 | 可以用 |
| 串流寫進表格 | PutRows | Flink、Kafka Connect 的 Iceberg 寫入元件 | ✅ 能 | 可以用 |
| 物件的說明資料 | 物件註記 | 用一張 Iceberg 表記錄 | ✅ 能 | 可以用 |
| 不經 CPU 的傳輸 | （Azure 與 NVIDIA 較積極） | NIXL 用戶端；RustFS、VersityGW 的實驗版本 | ❌ 不能 | 持續觀察 |
| AI 的短期記憶 | （沒有專屬服務） | vLLM、LMCache、Mooncake | ⚠️ 能接，但太慢 | 看情境 |

成熟度的定義：**可以用**是有正式版、有人在正式環境使用；**可以試**是功能完整但很新，先用在可以重建的資料；**持續觀察**是還在實驗階段。

### 5.2 「S3 相容」到底相容多少：8 套軟體實測

我們用同一支程式（AWS 官方 Python SDK，boto3 1.43.117）對 8 套免費開源的 S3 逐項呼叫，**檢查的不只是回應碼，還有資料真正變成什麼樣子** [實測]。

圖例：✅ 正確支援　❌ 明確拒絕（會報錯，安全）　⚠️ 忽略（回報成功，但沒有作用）　🛑 回報成功，**但資料被清空或蓋掉**

| 能力 | MinIO 社群版 | RustFS | SeaweedFS | VersityGW | Ceph | Garage | JuiceFS 閘道 | AIStore |
|---|:-:|:-:|:-:|:-:|:-:|:-:|:-:|:-:|
| **基本功** | | | | | | | | |
| 強一致性 | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| 分段上傳、範圍讀取 | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| 版本控制 | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ❌ | ⚠️ |
| 物件鎖定（防刪） | ✅ | ✅ | ✅ | ✅ | ✅ | ⚠️ | ❌ | ⚠️ |
| 生命週期規則 | ✅ | ✅ | ✅ | ❌ | ✅ | ✅ | ❌ | ❌ |
| **條件寫入** | | | | | | | | |
| 不存在才寫（32 人搶寫） | ✅ | ✅ | ✅ | ✅ | ✅ | ⚠️ | ⚠️ | ⚠️ |
| 沒被改過才寫（計數測試） | ✅ | ✅ | ✅ | ✅ | ✅ | ⚠️ | ⚠️ | ⚠️ |
| 分段上傳完成時的條件 | ✅ | ✅ | ✅ | ✅ | ✅ | ❌ | ⚠️ | ⚠️ |
| 條件刪除 | ⚠️ | ✅ | ✅ | ✅ | ✅ | ⚠️ | ⚠️ | ⚠️ |
| 條件複製 | ⚠️ | ✅ | ✅ | ✅ | ⚠️ | ⚠️ | ⚠️ | ⚠️ |
| **校驗碼** | | | | | | | | |
| 新的 CRC64 校驗碼 | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ | ⚠️ | ⚠️ |
| 校驗碼錯誤時拒收 | ✅ | ✅ | ✅ | ✅ | ⚠️² | ✅ | ⚠️ | ⚠️ |
| **新的寫入方式** | | | | | | | | |
| GetPart（邊傳邊讀） | ⚠️ | ⚠️ | ✅ | ✅ | ⚠️ | ⚠️ | ⚠️ | ❌ |
| 附加寫入 | ❌ | ❌ | 🛑 | 🛑 | 🛑 | 🛑 | 🛑 | 🛑 |
| 改名（RenameObject） | 🛑 | ❌ | ✅ | ❌ | 🛑 | 🛑 | 🛑 | 🛑 |
| 物件註記 | 🛑 | ❌ | 🛑 | ❌ | 🛑 | 🛑 | 🛑 | 🛑 |
| **新的服務** | | | | | | | | |
| S3 Tables API | ❌ | ◐³ | ✅ | ❌ | ❌ | ❌ | ❌ | ❌ |
| S3 Vectors API | ❌ | ✅ | ✅¹ | ❌ | ❌ | ❌ | ❌ | ❌ |

補充說明：

1. SeaweedFS 的 S3 Vectors 要另外啟動 `weed-vector` 程式，否則會回 503。
2. Ceph 會接受標頭裡寫錯的 SHA256 與 CRC 校驗碼；Content-MD5 有檢查。官方在 v21 列有相關修正（[版本說明](https://github.com/ceph/ceph/blob/main/doc/releases/umbrella.rst)）[官方]。我們測的是 20.2.4，不是最新版。
3. ◐ 表示部分支援。RustFS 只能用這套 API 建立與查詢 table bucket；表格本身要走標準的 Iceberg REST 介面，我們用 PyIceberg 建表、寫入、讀回都成功。
4. AIStore 測的是原生 bucket。它會把條件寫入轉給後端 S3 處理，所以掛在 MinIO 前面時結果會不同（[AIStore 文件](https://github.com/NVIDIA/aistore/blob/main/docs/s3compat.md)）[官方]。
5. JuiceFS 測的是社群版的 S3 閘道，不是它主要的檔案介面。

**怎麼讀這張表：**

- **基本功大家都及格。** 強一致性、分段上傳、範圍讀取，8 套全過。
- **條件寫入分成兩群。** 前五套可以放心拿來當鎖，或做 Delta、Lance 的多人寫入；後三套不行。Iceberg 的提交由 catalog 判斷，比較不受影響。
- **明確拒絕是好事。** ❌ 會讓程式立刻停下來，⚠️ 與 🛑 不會。附加、改名、註記這三個新的寫入函式，8 套裡只有 RustFS 全部明確拒絕；其餘 7 套至少有一個會回報成功、同時毀掉資料。
- **沒有一套全部支援。** SeaweedFS 覆蓋最廣，但是附加寫入與物件註記一樣會毀掉資料。

### 5.3 每一套適合做什麼、誰在維護

| 軟體 | 授權 | 適合 | 要先知道的事 |
|---|---|---|---|
| **MinIO 社群版**（現有） | AGPL-3.0 | 繼續當正本與資料湖 | 專案在 2026 年封存，之後官方只修付費版。要自己追蹤漏洞，並擋掉新 API（第 6.1 節） |
| **Ceph** | LGPL | 大規模、長期的正本；同時需要區塊與檔案 | 公開案例可達 150 PB 以上（[Infomaniak](https://www.ceph.io/assets/pdfs/events/2026/cd-zurich/8_Automating_Ceph_Failure_Response_Scale.pdf)）[獨立]。維運門檻最高。S3 Vectors 要等 v22；S3 Tables 還是未合併的提案 |
| **SeaweedFS** | Apache-2.0 | 大量小檔；想在一套軟體裡試表格與向量 | 每週發版、進展快。分散式向量搜尋與 RDMA 只在企業版。最大的公開案例是合合信息，用它當底層存放（[案例](https://juicefs.com/en/blog/user-stories/artificial-intelligence-model-training-unified-storage-solution)）[獨立] |
| **RustFS** | Apache-2.0 | 觀察中的 MinIO 後繼者；可重建資料的試驗 | 1.0 版在 2026/9 才發布。S3 Tables 仍是 Preview |
| **VersityGW** | Apache-2.0 | 把既有的高速檔案系統開放成 S3 | 本身不做備援，靠底下的檔案系統 |
| **AIStore** | MIT，沒有付費版 | 多台 GPU 反覆讀同一批訓練資料 | 是快取層，不是正本。2026 年有兩個 CVSS 9.8 的漏洞，要用 5.2 以上並放在內網 |
| **JuiceFS 社群版** | Apache-2.0 | 需要完整檔案介面的工作區 | 讀不到 MinIO 裡既有的物件；共用快取只在企業版 |
| **CubeFS** | Apache-2.0 | 需要檔案系統加上大量小檔 | 是一套獨立的儲存；開發活動在 2026 年第四季明顯變少 |
| **Garage** | AGPL-3.0 | 小規模、多地點的一般存放 | 結構上做不到條件寫入，不適合 Delta、Lance 的多人寫入 |

**AIStore、CubeFS、JuiceFS 三者最容易混淆，差別在這裡：**

| | AIStore | CubeFS | JuiceFS 社群版 |
|---|---|---|---|
| **是什麼** | S3 前面的高速層 | 完整的檔案系統，也有 S3 介面 | 架在 S3 上面的檔案系統 |
| **正本在哪裡** | 後端（可以是 MinIO） | CubeFS 自己 | 後端的 bucket，但切成區塊 |
| **現有 MinIO 的資料能不能直接用** | ✅ 能，第一次讀取時拉進來 | ❌ 要複製過去 | ❌ 要匯入，原格式看不到 |
| **應用程式怎麼讀** | S3 或自己的 API | 掛載目錄、S3 | 掛載目錄 |
| **最適合** | 反覆讀取的訓練資料 | 需要多人共用的檔案系統 | 想把 S3 當共用磁碟用 |

**誰在寫這些程式，也是選型的一部分。** 我們統計了過去 12 個月的程式提交（到 2026/12/24，排除機器人）[推估]：

| 專案 | 12 個月的提交 | 其中最近 3 個月 | 參與人數 | 前兩位作者占比 | 主要貢獻者 |
|---|--:|--:|--:|--:|---|
| Ceph | 8,173 | 2,944 | 319 | 10% | IBM 與 Red Hat 約 60% |
| SeaweedFS | 8,749 | 5,349 | 264 | 84% | 兩位核心作者 |
| RustFS | 7,383 | 2,705 | 200 | 69% | 少數核心作者 |
| AIStore | 1,789 | 622 | 39 | 65% | NVIDIA 員工 |
| JuiceFS 社群版 | 785 | 258 | 87 | 38% | Juicedata 約 61% |
| VersityGW | 665 | 256 | 76 | 53% | Versity 公司主導 |
| Garage | 393 | 112 | 59 | 50% | Deuxfleurs 組織主導 |
| CubeFS | 376 | 16 | 25 | 39% | OPPO 約 94% |
| MinIO 社群版 | 2 | 0 | 1 | 100% | 已封存 |

提交次數只代表活躍程度，不代表品質。看這張表的重點是：**每個專案都相當依賴少數幾個人或一家公司。** 參與者最多的 Ceph，也有六成來自 IBM 集團。所以要堅持開放的格式與標準的 S3 介面，讓每一套都能隨時換掉。

### 5.4 免費版沒有的功能

以下功能**只在付費版**，規劃時不要算進去：

| 專案 | 只在付費版的功能 | 來源 |
|---|---|---|
| MinIO | 內建 Iceberg catalog、RDMA、新功能與修正都在 AIStor | [MinIO](https://www.min.io/blog/the-complete-gpu-storage-stack-aistor-memkv-architecture-guide) [廠商] |
| SeaweedFS | 分散式向量搜尋、RDMA、QoS、自動修復 | [SeaweedFS](https://seaweedfs.com/docs/comparison/) [廠商] |
| Lakekeeper | 合併小檔、過期快照、清孤兒檔 | [Lakekeeper](https://github.com/lakekeeper/lakekeeper/blob/main/docs/docs/table-maintenance.md) [官方] |
| LanceDB | 分散式查詢與託管索引 | [LanceDB](https://docs.lancedb.com/enterprise/v1-17-0/basics/embedded-vs-enterprise.md) [官方] |
| JuiceFS | 多節點共用快取、RDMA | [JuiceFS](https://github.com/juicedata/juicefs/blob/main/docs/en/introduction/comparison/juicefs_vs_3fs.md) [官方] |
| Alluxio | 開源版已停滯，AI 功能都在企業版 | [Alluxio](https://alluxio.io/editions) [廠商] |

### 5.5 生態系的動向：新平台預設附什麼儲存

很多開源 AI 平台會自帶一套物件儲存。2026 年，原本附 MinIO 的平台陸續換掉了：

| 平台 | 現在預設附的儲存 | 來源 |
|---|---|---|
| NVIDIA RAG Blueprint | 2.6.0 起由 MinIO 換成 SeaweedFS | [版本說明](https://github.com/NVIDIA-AI-Blueprints/rag/blob/main/docs/release-notes.md) [官方] |
| Kubeflow | 預設的 artifact store 已換成 SeaweedFS | [安裝文件](https://github.com/kubeflow/manifests/blob/master/README.md) [官方] |
| MLflow 的範例部署 | RustFS（還是 alpha 版映像檔） | [設定檔](https://github.com/mlflow/mlflow/blob/master/docker-compose/docker-compose.yml) [官方] |
| Milvus 3.0 | 仍是 2024/12 的 MinIO | [設定檔](https://github.com/milvus-io/milvus/blob/master/deployments/docker/standalone/docker-compose.yml) [官方] |

**對我們的意義不是要跟著換**，而是兩個提醒：

1. 這些平台附的儲存是給展示用的，多半是單機、舊版或 alpha 版。導入時**請指到我們現有的 MinIO**，不要讓每個平台各帶一套。
2. 上游越來越少用 MinIO 社群版做測試。升級任何平台之前，要自己先跑過一次相容性測試。第 5.2 節的測試程式可以直接拿來用。

### 5.6 公開案例：別人怎麼組合

| 誰 | 怎麼組 | 規模 | 對我們的提示 |
|---|---|---|---|
| **合合信息**（文字辨識與 AI） | SeaweedFS 存放大容量資料，JuiceFS 提供統一的檔案介面，BeeGFS 當共用快取（[案例](https://juicefs.com/en/blog/user-stories/artificial-intelligence-model-training-unified-storage-solution)，2025/7）[獨立] | 全公司「hundreds of petabytes」，其中 JuiceFS 管理數十 PB | 幾套開源軟體各做一件事，上層只露出一種介面 |
| **SmartMore**（工業檢測 AI） | JuiceFS 加 SeaweedFS 放 PB 級的資料，小規模的部分用 MinIO（[案例](https://juicefs.com/en/blog/user-stories/ai-training-storage-selection-seaweedfs-juicefs)，2023/12）[獨立] | 一個專案一週可能產生數 TB；線掃描影像單張可到數百 MB 甚至 GB | 資料形態和晶圓、缺陷影像接近：少數超大檔，加上大量小檔 |
| **Infomaniak**（瑞士雲端業者） | 用 Ceph 提供 S3 與區塊儲存（[簡報](https://www.ceph.io/assets/pdfs/events/2026/cd-zurich/8_Automating_Ceph_Failure_Response_Scale.pdf)，2026/10）[獨立] | S3 共 150 PB 以上，標準的一套叢集是 6 到 29 PB | 規模大的時候切成多套叢集，不養一套巨大的 |
| **DeepSeek**（大型語言模型） | 自己開發 3FS 存放 KV cache，介面不是 S3（[論文](https://github.com/deepseek-ai/3FS/blob/vnext/docs/3fs_paper.pdf)，2026/12）[官方] | 約 100 PiB 快閃 | 極端的速度需求會離開 S3，但那是少數 |

**共同點：沒有人只靠一套軟體。** 大家都是用一套便宜耐用的底層，再依工作負載加上需要的那一層。這正是第 7 章參考架構的想法。

## 第 6 章　我們自己動手測的結果

### 本章重點

- **新函式打到舊伺服器，會回報成功但毀掉資料。** 我們重現了問題，也測過兩種有效的防護。
- **合併小檔是最划算的一步。** 不換儲存、不加系統，就有 S3 Tables 的主要效果。
- **向量搜尋可以直接放在現有 MinIO 上。** 用函式庫就能做，不一定要新的資料庫。
- 所有測試都在一台 4 核心的虛擬機上做，**只看相對差距**，不代表正式環境的效能。方法在附錄 B。

### 6.1 新函式打到舊伺服器：回報成功，資料卻毀了

**怎麼發生的。** 開發者把 AWS SDK 升級到新版，自動完成清單裡多了幾個好用的函式。程式照常連到 MinIO，呼叫也回報成功。我們用 MinIO 社群版封存前最後的版本，照這個情境實際做了一次 [實測]：

| 程式呼叫 | MinIO 回應 | 資料實際變成什麼 |
|---|---|---|
| `rename_object`：把 `a.bin` 改名成 `b.bin` | 200 成功 | `b.bin` 是**空的**，`a.bin` 還在原處 |
| `rename_object`：改名成已經存在的 `keep.bin` | 200 成功 | `keep.bin` 原本的內容**被清空** |
| `put_object_annotation`：替影像 `img.png` 加一段說明 | 200 成功 | 影像不見了，`img.png` 的內容**變成那段說明** |
| `put_object` 加上 `WriteOffsetBytes`：在尾端附加 | 400 失敗 | 沒有受損 |

**原因。** 這些新函式送出去的都是一般的 `PUT`，只是網址或標頭多了一個參數：

```text
PUT /bucket/b.bin?renameObject                     body: (empty)
PUT /bucket/img.png?annotation&annotationName=ctx  body: the annotation text
PUT /bucket/log.txt                                body: only the new lines
    x-amz-write-offset-bytes: 6
```

不認得參數的伺服器會直接忽略它，把請求當成「寫入一個新物件」，於是用空內容或註記內容蓋掉原本的檔案。**這不是 MinIO 特有的問題**：第 5.2 節的 8 套軟體裡，有 7 套至少中了一項。

**怎麼防。** 三道防線，前兩道都實際測過 [實測]：

**第一道，在入口擋掉。** 在 MinIO 前面的反向代理加上這段設定。以 nginx 為例：

```nginx
# 放在 http { } 裡
map $args $new_api {
    default 0;
    "~*(^|&)(renameObject|annotation)(=|&|$)" 1;
}
map $http_x_amz_write_offset_bytes $append { default 1; "" 0; }

# 放在指向 MinIO 的 server { } 裡
ignore_invalid_headers off;
if ($new_api) { return 501; }
if ($append)  { return 501; }
proxy_set_header Host $http_host;   # 簽章包含 Host，必須原樣轉送
```

如果前面已經有負載平衡器，把規則加在那裡就好，不必為此多加一層。

加上之後，上面的危險呼叫全部收到 501，資料完好。我們把 23 項相容性測試再跑一次，21 項結果和直連 MinIO 相同，只有改名與註記這兩項由「毀掉資料」變成「明確拒絕」。

**第二道，重要的 bucket 開啟版本控制。** 在 MinIO 與 Ceph 上，物件被清空或蓋掉之後，**上一個版本都還讀得到**，可以救回來。版本控制會多佔空間，要搭配「舊版本保留幾天」的生命週期規則。影像、模型這類寫入後很少改的資料最適合；Iceberg 表會不斷產生與刪除檔案，開之前要先算過空間。

**第三道，升級 SDK 之前先測。** 本報告附的測試程式（附錄 B）可以直接對測試環境跑一次。AWS 之後還會推出新函式，入口規則也要跟著檢查。

### 6.2 小檔合併前後：同一張表，快了幾倍

**情境。** 一張量測資料表每分鐘寫入一批，連續一天，共 1,440 批、8,640 萬列、1.8 GB。這是串流寫入很常見的樣子。資料放在 MinIO，用 Trino 查詢，**全程沒有換任何軟體**，只執行第 4.3 節那幾個維護指令 [實測]：

| 階段 | 資料檔 | 查一個批號 | 這個查詢的 S3 請求 | 這個查詢的讀取量 | 另一個查詢：算各參數平均 |
|---|--:|--:|--:|--:|--:|
| **合併前** | 1,440 個 | 7.95 秒 | 2,884 次 | 1,850 MB | 6.50 秒 |
| **合併後** | 2 個 | 1.79 秒 | 201 次 | 1,195 MB | 1.84 秒 |
| **合併並依批號排序** | 2 個 | 0.27 秒 | 34 次 | 128 MB | 1.46 秒 |
| **再清掉舊版本** | 2 個 | 0.29 秒 | 34 次 | 128 MB | 1.34 秒 |

**看到四件事：**

1. **合併小檔就快 4.4 倍，加上排序快 29 倍。** 合併減少的是請求數；排序讓 Trino 可以直接跳過不相關的段落，讀取量由 1,850 MB 降到 128 MB。
2. **排序只對排序的欄位有效。** 我們也測了「某一小時內每台機台的最大值」：合併前 2.12 秒、排序後 2.01 秒，幾乎沒有差別，因為排序的是批號，不是時間。所以要先問「大家最常用什麼條件查」，再決定排序或分區。
3. **寫入也會越來越慢。** 每次提交由一開始的 0.17 秒，到一天結束時變成 1.02 秒，慢了 6 倍。原因是 Iceberg 每次提交都要重寫一份完整的清單，列出所有還留著的版本與檔案索引，清單越來越長。這是用 PyIceberg 量的；換成別的引擎，道理一樣，程度會不同 [推估]。
4. **只合併、不清理，空間反而變大。** 合併會寫出新檔，舊檔要等快照過期才會刪掉：

| 階段 | 資料檔佔用 | metadata 佔用 | 合計 |
|---|--:|--:|--:|
| 合併前 | 1.8 GB（1,440 個） | 691 MB（4,321 個） | 2.5 GB |
| 合併後 | 3.2 GB（1,442 個） | 692 MB（4,325 個） | 3.9 GB |
| 合併並依批號排序 | 4.7 GB（1,444 個） | 694 MB（4,330 個） | 5.4 GB |
| 再清掉舊版本 | 1.5 GB（2 個） | 85 MB（104 個） | 1.6 GB |

合併前光是 metadata 就有 4,321 個檔案、691 MB，是資料本身的 38%。

**花了多少時間。** 這台小機器上，合併花 65 秒，排序花 8.5 分鐘，清理花 7 秒。正式環境應該每小時處理新增的部分，不要一次處理一整天。

**和 AWS 的測試對照。** AWS 用 3 TB 的 TPC-DS 比較 1 MB 小檔與合併後的檔案，整體快 2.26 倍（第 2.2 節）。方向一致：效果來自檔案的大小與排列，不是來自換儲存。

### 6.3 向量搜尋：四種免費開源的做法

同樣的 10 萬筆、768 維向量，分別用四種方式存放與查詢 [實測]：

| 做法 | 要不要另外架服務 | 寫入 10 萬筆 | 找前 10 名，沒有索引 | 找前 10 名，有索引 | 有索引，再加過濾條件 |
|---|---|--:|--:|--:|--:|
| **Lance**，資料放 MinIO | 不用，是函式庫 | 5 秒 | 394 毫秒 | 14 毫秒 | 9 毫秒 |
| **SeaweedFS** 的 S3 Vectors | 要，外加兩個輔助程式 | 87 秒 | 204 毫秒 | 51 毫秒 | 393 毫秒 |
| **RustFS** 的 S3 Vectors | 要，索引維護要手動打開 | 99 秒 | 1,648 毫秒 | 162 毫秒 | 293 毫秒 |
| **Trino** 直接算距離，資料放 MinIO | 不用，現有系統 | 2 秒 | 1,090 毫秒 | 沒有索引功能 | 927 毫秒（沒有索引） |

查詢時間是 100 個不同問題的中位數（Trino 是 20 個）。四種做法都找到和標準答案完全相同的前 10 名，但這是合成資料，真實資料的召回率會低一些。

**程式長什麼樣子。** 下面三段都是我們實際跑過的呼叫方式，只換了名稱：

```python
# 1. Lance：函式庫，檔案放在現有的 MinIO
ds = lance.write_dataset(table, "s3://ai/defect.lance", storage_options=opts)
ds.create_index("v", "IVF_FLAT", num_partitions=256, metric="cosine")
ds.to_table(columns=["id"], filter="step = 3", prefilter=True,
            nearest={"column": "v", "q": q, "k": 10, "nprobes": 20})

# 2. S3 Vectors API：雲端、SeaweedFS、RustFS 都是同一套寫法，只有 endpoint_url 不同
v = boto3.client("s3vectors", endpoint_url="http://...")
v.create_vector_bucket(vectorBucketName="ai")
v.create_index(vectorBucketName="ai", indexName="defect",
    dataType="float32", dimension=768, distanceMetric="cosine")
v.put_vectors(vectorBucketName="ai", indexName="defect",
    vectors=[{"key": "img-001", "data": {"float32": emb}, "metadata": {"step": 3}}])
v.query_vectors(vectorBucketName="ai", indexName="defect", topK=10,
    queryVector={"float32": q}, filter={"step": 3}, returnMetadata=True)
```

```sql
-- 3. Trino：直接用 SQL 算距離
SELECT id FROM defect WHERE step = 3
ORDER BY cosine_distance(v, ARRAY[REAL '0.12', REAL '-0.03' /* 共 768 個 */]) LIMIT 10
```

**看到四件事：**

1. **Lance 最快，而且不必加伺服器。** 它是一個函式庫，資料就是 MinIO 上的一組檔案，建索引花 9 秒。代價是查詢由應用程式自己執行：第一次查詢要先把索引讀進記憶體，花了 167 毫秒；沒有現成的帳號權限，也沒有服務端。
2. **S3 Vectors 的 API 已經可以在自己的機房跑。** SeaweedFS 與 RustFS 都能直接用 AWS 的 SDK 呼叫，程式碼和雲端一樣。寫入比較慢，部分原因是每筆向量都要轉成 JSON 再經過 API 傳送 [推估]。
3. **索引維護沒打開，就是每次全部掃一遍。** RustFS 剛寫完時每次查詢要 1.65 秒，背景把索引建好之後變成 0.16 秒。它的索引維護**預設是關閉的**，沒打開時查詢一樣會成功，只是慢，很容易沒發現。背景維護在紀錄檔裡也出現過 4 次衝突之類的錯誤，之後才完成，看得出來還很新。
4. **Trino 慢，但是夠用。** 十萬筆直接用 SQL 算距離大約 1.1 秒，不必學新工具，還能和其他表一起查。數量在幾十萬筆以內、一天查幾次的情境，這樣就夠了。

### 6.4 之前測過的：檔案寫法與讀取放大

這些是我們稍早在同樣規格的機器上做的測試，和本報告的主題直接相關 [實測]：

| 測試 | 結果 | 說明 |
|---|---|---|
| **從 50 萬筆向量取 256 筆，Trino** | 預設寫法 4.97 秒；調過寫法 0.48 秒；再加 Trino 內建快取 0.34 秒 | 同一套 MinIO |
| **同一個查詢，換成 AIStore** | 預設寫法 5.14 秒；調過寫法 0.35 秒 | 只換儲存、不改寫法，沒有變快 |
| **從 8 MiB 物件讀 4 KiB** | MinIO 要從磁碟讀出 751 KB | 為了驗證資料完整性，屬於正常設計 |
| **50 萬筆向量，Lance 找前 10 名** | 33 毫秒（資料在 MinIO） | 索引已在用戶端記憶體 |

**把 6.2 到 6.4 放在一起看，結論很一致：先把資料排好，再談換儲存。**

## 第 7 章　用在我們的環境：參考架構

### 本章重點

- 現有的 MinIO + Trino + Iceberg **不用替換**，它已經具備下一世代的地基。
- 新能力一層一層往上加：先做不需要新系統的，再小規模試，最後才考慮新的一層。
- 三個原則：**只認一份正本、其他都能重建、格式一律開放。**

### 7.1 先盤點：已經有什麼，還差什麼

| 下一世代的能力 | 現在的狀態 | 還差什麼 |
|---|---|---|
| 強一致性、條件寫入 | ✅ MinIO 社群版最後的版本支援 | 先確認線上的版本；刪除與複製的條件會被忽略，不要依賴 |
| 開放的表格格式 | ✅ 已經用 Iceberg | 小檔合併與舊版本清理有沒有定時跑 |
| 查詢端快取 | ⚠️ Trino 有，預設關閉 | 打開設定，準備本機 SSD |
| 新 API 的防護 | ❌ MinIO 本身沒有 | 在入口擋掉（第 6.1 節） |
| 向量搜尋 | ❌ MinIO 本身沒有 | 加上 Lance 函式庫，不必加伺服器 |
| 用路徑讀 S3 | ❌ MinIO 本身沒有 | 需要的團隊用 Mountpoint 掛載 |
| 獨立高速層 | ❌ 不在現有組合裡 | 量過之後，確定是儲存慢才加 |

這張表依公開資訊與我們對 MinIO 社群版的測試整理，**實際環境的設定要再確認** [推估]。

### 7.2 參考架構

```text
 users        dashboards    notebooks     AI services     engineering tools
                  |             |              |                  |
 engines        Trino     Python / Lance   vLLM / PyTorch     file mount
                  |             |              |                  |
 hot tier     ( cache on NVMe: rebuildable copies only, add when needed )
                  |             |              |                  |
 formats      Iceberg tables   Lance sets   model files     images, documents
              + catalog + scheduled maintenance (one owner per table)
                  |             |              |                  |
 guard        reverse proxy: reject unknown S3 calls, keep access logs
                  |
 durable S3   MinIO (existing): the only system of record, versioning on
```

由下往上看：

| 層 | 職責 | 我們現在用什麼 | 可以加什麼（都是免費開源） |
|---|---|---|---|
| **耐久層** | 保存唯一的正本 | MinIO 社群版 | 重要的 bucket 開啟版本控制 |
| **防護層** | 擋掉不認得的呼叫、留下紀錄 | 待確認 | nginx、HAProxy、Envoy 任選 |
| **格式層** | 讓任何引擎都讀得懂 | Iceberg + Parquet | Lance；catalog 需要細緻權限時用 Polaris 等 |
| **高速層** | 放可以重建的熱資料 | 無 | Trino 內建快取；有需要再評估 AIStore 等 |
| **引擎層** | 計算 | Trino | Lance、Milvus、Model Streamer、vLLM |

**為什麼這樣分層：**

1. **只認一份正本。** 備份照做，但是以哪一份為準要說得清楚。快取、索引、向量、特徵表都可以從正本重建，所以可以大膽嘗試新軟體。試壞了，刪掉重來。
2. **格式開放，引擎就能換。** 十年後 Trino 或 MinIO 可能都換過了，但 Parquet 與 Iceberg 檔案還讀得到。
3. **每層只做一件事。** 換掉高速層不影響正本，換掉引擎不必搬資料。

### 7.3 如果是全新的環境，會怎麼選

這一節回答「從零開始會怎麼設計」，**不是建議替換現有系統** [推估]：

| 層 | 首選 | 理由 | 規模較小時 |
|---|---|---|---|
| 耐久層 | Ceph | 公開案例規模最大，參與開發的人最多（第 5.3 節） | SeaweedFS，一套就有表格與向量 |
| 高速層 | 先不加；需要時用 AIStore 加 NVMe | 為 GPU 反覆讀取設計，MIT 授權 | Trino 內建快取就夠 |
| Catalog | Apache Polaris | Apache 頂級專案，標準 REST 介面 | SeaweedFS 內建 |
| 表格維護 | Spark 或 Trino 排程 | 最成熟 | SeaweedFS 內建 |
| 向量 | Lance；多人高頻查詢用 Milvus | 都直接放在 S3 上 | 同左 |

### 7.4 六個應用情境

以半導體製造常見的資料為例。是否適用，要由各團隊確認：

| 情境 | 怎麼做 | 用到的新能力 | 需要新系統嗎 |
|---|---|---|---|
| **相似缺陷影像搜尋** | 影像放 MinIO；用模型轉成向量，存進 Lance；找到最像的 20 張，再用 ID 接回 Iceberg 的批號、機台、站點 | 向量搜尋（4.4） | 不用，只加函式庫 |
| **技術文件問答** | 文件切段轉成向量；關鍵字加向量混合搜尋；回答附上原文連結 | 向量搜尋、模型載入 | 需要模型服務；向量庫可用 Lance 或 Milvus |
| **量測與機台資料** | 串流每分鐘寫入 Iceberg；每小時合併；依批號排序 | 表格維護（4.3） | 不用，加排程 |
| **模型與資料集版本** | 檔案一旦寫入就不改；用條件寫入更新「目前版本」指標 | 條件寫入（4.1） | 不用 |
| **大型模擬輸出** | 分段平行上傳；其他工具用 Mountpoint 唯讀掛載 | 大物件、檔案介面（4.5、4.6） | 不用，裝用戶端 |
| **日誌、追蹤、監控** | Loki、Tempo、Thanos 都把資料放到 MinIO | 以 S3 為唯一磁碟（2.5） | 需要這些服務本身 |

**相似缺陷影像搜尋**最適合當第一個展示：看得到成果、資料可以重建、不動現有系統。學術上已有先例，2026 年 4 月的 SemiFA 就用影像向量做半導體失效分析（[arXiv 2604.13236](https://arxiv.org/abs/2604.13236)）[學術]。

### 7.5 每個角色現在可以做的事

| 你是 | 現在就能做 | 不要做 |
|---|---|---|
| **應用開發** | 用 `If-None-Match` 寫入避免互相覆蓋；大檔用 SDK 的分段平行傳輸 | 對 MinIO 呼叫改名、註記、附加寫入這些新函式 |
| **資料工程** | 為每張表排程合併與清理；常用篩選欄位設定排序 | 讓兩套工具同時維護同一張表 |
| **AI／ML** | embedding 用 Lance 或調過的 Parquet 存；模型用平行載入 | 用 `*` 讀整張表再篩選；把向量當成可以公開的資料 |
| **平台與儲存** | 在入口擋掉新 API；重要 bucket 開版本控制；升級前跑相容性測試 | 為 RDMA 先買設備 |
| **主管** | 看「資料有沒有正本、能不能重建、格式開不開放」三個問題 | 用單一效能數字決定換系統 |

## 第 8 章　風險與常見誤解

### 本章重點

- 最大的風險不是速度，是**不會報錯的錯誤**：回報成功但資料已經壞了、索引沒建起來、兩邊資料不一致。
- 新技術先用在「掉了可以重建」的資料上。

### 8.1 要防的事

| 風險 | 會發生什麼 | 怎麼防 |
|---|---|---|
| **新 SDK 呼叫舊伺服器** | 回報成功，但物件被清空或蓋掉 | 入口擋掉、開版本控制、升級 SDK 前先測（第 6.1 節） |
| **MinIO 社群版已封存** | 官方之後的漏洞修補只進付費版 | 只開放內網、限制可呼叫的功能、固定追蹤漏洞公告 |
| **維護與索引預設關閉** | 一開始很快，幾個月後越來越慢 | 上線檢查表加上「維護排程有沒有開、上次成功是什麼時候」 |
| **清理工具誤刪** | 還在用的檔案被當成垃圾刪掉 | 一張表一套工具；保留時間不要低於 7 天 |
| **套件被植入惡意程式** | PyMilvus 3.0.6 與 3.1.0rc122 曾被植入惡意程式，要用 3.0.7 以上（[Milvus](https://milvus.io/blog/announcing-milvus-3-lake-native-vector-search-and-a-more-powerful-retrieval-engine.md)）[官方] | 固定版本、用公司內部套件庫、比對雜湊值 |
| **新軟體的資安漏洞** | 2026 年 AIStore 有兩個 CVSS 9.8 的漏洞（[CVE-2026-24270](https://github.com/CVEProject/cvelistV5/blob/main/cves/2026/24xxx/CVE-2026-24270.json)、[CVE-2026-65175](https://github.com/CVEProject/cvelistV5/blob/main/cves/2026/65xxx/CVE-2026-65175.json)）[官方] | 放在隔離的內部網路，只用已修補的版本 |
| **向量洩漏原始內容** | 從向量可以反推文字或影像 | 向量的權限與機密等級和原始資料相同 |
| **專案依賴少數人** | 主要作者或公司離開，專案就停擺（第 5.3 節） | 選開放格式與標準介面，保留隨時能換掉的能力 |

### 8.2 六個常見誤解

**「換一套更快的儲存，就會變快。」** 不一定。我們的實測裡，同一套 MinIO 只改檔案寫法，Trino 查詢就由 4.97 秒變成 0.48 秒；反過來，寫法不好的檔案搬到最快的儲存上，還是要 5 秒 [實測]。

**「都是 S3 相容，所以可以互換。」** 第 5.2 節的 8 套軟體，沒有兩套結果相同。相容的是常用功能，不是全部。

**「S3 Vectors 會取代向量資料庫。」** AWS 自己把它定位成儲存層，高頻率、低延遲的查詢仍建議搬到 OpenSearch（[AWS](https://aws.amazon.com/blogs/aws/amazon-s3-vectors-now-generally-available-with-increased-scale-and-performance)）[官方]。

**「有了檔案介面，就不需要檔案伺服器。」** 編譯、資料庫、大量小檔反覆改寫，仍然適合真正的檔案系統。

**「AWS 有的，我們都要有。」** AWS 自己也不再對新客戶開放 S3 Select 與 Object Lambda（第 1.3 節）。先看有沒有開放規格、有沒有實際需求。

**「MinIO 社群版不能用了，要趕快換。」** 現有功能仍然正常：條件寫入正確、單一物件可到 50 TiB、強一致性通過測試 [實測]。要處理的是**維護風險**，不是功能不足。有計畫地降低風險，比倉促搬移安全。

## 第 9 章　現在、接下來、持續觀察

### 9.1 現在就能做，不需要新系統

| 項目 | 做法 | 怎麼知道有效 |
|---|---|---|
| **擋掉危險的新 API** | 在 MinIO 前面的反向代理加一條規則；重要 bucket 開版本控制 | 用第 6.1 節的測試呼叫，應該收到 501 |
| **表格定時維護** | 每張 Iceberg 表排程合併、過期快照、清孤兒檔 | 檔案數、平均檔案大小、查詢時間、請求數 |
| **打開 Trino 快取** | `fs.cache.enabled=true`，用本機 SSD | 同一查詢第二次的時間 |
| **把相容性測試放進升級流程** | 升級 SDK、引擎或儲存之前，先跑第 5.2 節的測試程式 | 結果與上一次相同 |

### 9.2 接下來，用可以重建的資料小規模試

| 項目 | 第一個試驗 | 停止條件 |
|---|---|---|
| **向量搜尋** | 一批缺陷影像或技術文件，用 Lance 放在現有 MinIO | 使用者覺得找到的東西沒有用；或查詢時間超過需求 |
| **調整檔案寫法** | 一張被 AI 程式反覆讀取的表 | 讀取時間沒有明顯下降 |
| **檔案掛載** | 一個只會讀路徑的工具，用 Mountpoint 唯讀掛載 | 工具需要改寫既有檔案 |
| **模型平行載入** | 一個推論服務，直接從 MinIO 載入模型 | 啟動時間的瓶頸不在讀取 |

### 9.3 持續觀察，看到訊號再動

| 項目 | 現在 | 看到什麼再行動 |
|---|---|---|
| **S3 over RDMA** | 標準制定中，開源實作都是實驗性 | SNIA 規格定案，而且有兩套開源伺服器進入正式版 |
| **Iceberg v4** | 提案階段 | 規格定案，Trino 宣布支援 |
| **Vortex 與新一代 Parquet** | Iceberg 整合開發中 | Iceberg 與 Trino 正式支援 |
| **RustFS** | 1.0 版推出三個月 | 出現具名的大規模正式用戶、S3 Tables 離開 Preview |
| **Ceph v22** | S3 Vectors 已合併到開發版 | 正式版推出 |
| **Kafka Diskless Topics** | 方向已通過，細部設計討論中 | 進入正式版 |
| **獨立高速層** | 有成熟的開源選擇 | 有兩種以上的程式反覆隨機讀取同一批資料，而且量過發現儲存是瓶頸 |

## 第 10 章　限制與還不知道的事

**這份報告的限制：**

- 所有自己做的測試都在**一台 4 核心的虛擬機**上，用合成資料，只適合比較相對差距，不能當成正式環境的效能。
- 相容性測試只看單一節點的行為，沒有測多節點、斷線、磁碟故障。
- 軟體更新很快。版本以 2026/12/25 為準；Ceph 測的是 20.2.4，不是最新版。
- 標示 [廠商] 的數字沒有經過我們驗證。

**關於我們自己的環境，還需要確認：**

1. MinIO 是哪一個版本？比較舊的話，條件寫入等功能要重新測過。
2. 現在有多少筆向量、多少張會被 AI 程式讀取的表？
3. Iceberg 表有沒有定時合併與清理？平均檔案多大？
4. MinIO 是一套叢集，還是分布在不同 IP 的好幾套？前面有沒有反向代理？
5. 各團隊使用的 AWS SDK 是哪個版本？有沒有人用過第 6.1 節的新函式？
6. 哪些資料一定要用檔案路徑存取？

這六個問題有了答案，第 9 章的順序就可以排得更準。

## 附錄 A　名詞表

| 名詞 | 白話說明 |
|---|---|
| **S3** | 用 HTTP 存取檔案的介面。原本是 AWS 的服務，現在是業界共同語言，MinIO 等軟體都支援 |
| **物件、bucket** | 物件是一個檔案加上它的屬性；bucket 是放物件的容器 |
| **強一致性** | 寫入成功之後，任何人立刻讀到的都是新內容 |
| **條件寫入、CAS** | 「內容還是我看到的那一版，才讓我寫」。CAS 是 compare-and-swap 的縮寫 |
| **ETag** | 物件內容的指紋，條件寫入用它來判斷有沒有變 |
| **版本控制（versioning）** | 覆寫或刪除時保留舊版本，可以救回來 |
| **erasure coding** | 把資料切成幾份再加上備援份，壞掉幾份仍可還原，比存三份省空間 |
| **範圍讀取（range read）** | 只讀檔案中間的一段 |
| **讀取放大** | 只要 4 KB，實際從磁碟讀了幾百 KB |
| **Parquet** | 分析用的欄式檔案格式。內部分成 row group 與 page |
| **頁面索引（page index）** | Parquet 檔案裡的目錄，有了它就不必整段讀 |
| **Iceberg** | 讓一堆 Parquet 檔案變成一張可以交易、可以回到過去版本的表 |
| **Catalog** | 記錄「這張表現在是哪一版」的服務 |
| **快照（snapshot）** | Iceberg 表某一刻的完整狀態 |
| **合併小檔（compaction）** | 把很多小檔重寫成少數大檔 |
| **孤兒檔（orphan file）** | 沒有任何快照指到的檔案，佔空間但沒有用 |
| **湖倉（lakehouse）** | 資料放在物件儲存，用起來像資料倉儲 |
| **向量、embedding** | 用一串數字代表一張影像或一段文字的意思，距離近表示相似 |
| **ANN、IVF** | 近似搜尋：只比對最可能的一小部分，用一點點準確度換取速度 |
| **召回率（recall@10）** | 真正最像的十筆，系統找到了幾筆 |
| **RAG** | 先搜尋相關文件，再讓語言模型根據文件回答 |
| **KV cache** | 語言模型讀過文章後的中間結果，存下來可以避免重算 |
| **RDMA** | 網路卡直接把資料放進對方記憶體，不經過 CPU |
| **AGPL、Apache-2.0、MIT** | 開源授權。AGPL 要求以網路提供服務時也要公開修改；後兩者幾乎沒有限制 |
| **開放核心（open core）** | 核心免費開源，部分功能只在付費版 |

## 附錄 B　測試方法

**環境。** 一台 4 核心、15 GB 記憶體的虛擬機，所有伺服器與用戶端都在同一台，走本機網路。每套軟體各自啟動、測完關閉，資料目錄每次清空。

**受測版本：**

| 軟體 | 版本 | 設定 |
|---|---|---|
| MinIO 社群版 | 封存前最後的原始碼（commit 7aac2a2c）自行編譯 | 4 個磁碟目錄 |
| RustFS | 1.1.0 | 4 個磁碟目錄 |
| SeaweedFS | 4.59，向量搜尋另啟動 weed-vector 與 weed-worker | 單一節點 |
| VersityGW | 1.12.0 | POSIX 後端，開啟版本目錄 |
| Ceph | 20.2.4 | 1 個 mon、1 個 OSD、1 個 RGW |
| Garage | 2.6.0 | 單一節點 |
| JuiceFS | 1.4.2 社群版 | S3 閘道，SQLite metadata |
| AIStore | 5.3.rc1 | 1 個 proxy、1 個 target，原生 bucket |
| Trino | 484 | JDBC catalog（PostgreSQL） |

**相容性測試（第 5.2 節）。** 用 boto3 1.43.117 逐項呼叫。每一項都在呼叫之後重新讀回物件，確認內容真的符合預期。條件寫入另外做競爭測試：32 個執行緒同時建立同一個物件，重複 30 輪；16 個執行緒各更新同一個物件 25 次，檢查最後是不是剛好 400。強一致性做 300 輪「寫入、立刻讀、覆寫、立刻讀、刪除、立刻列出」。

**毀損確認（第 6.1 節）。** 攔截 SDK 實際送出的請求，記錄方法、網址與標頭，再讀回物件內容。

**小檔合併（第 6.2 節）。** 用 PyArrow 產生 1,440 個 Parquet 小檔，每檔 6 萬列、約 1.3 MB，模擬每分鐘寫入一次、連續一天。每個檔案各做一次 Iceberg 提交。Trino 與 MinIO 之間放一個計數代理，記錄請求數與傳輸量。每個查詢先跑一次暖機，再跑 5 次取中位數。Trino 的檔案快取（`fs.cache`）沒有打開。Trino 協調節點預設會把小檔留在記憶體，所以合併前的「某一小時」查詢（只碰到 60 個小檔）重複執行時沒有發出 S3 請求。

**向量搜尋（第 6.3 節）。** 10 萬筆、768 維的合成向量，分成 400 群再加上雜訊。用 100 個查詢（Trino 用 20 個），以 numpy 全部掃描的結果當標準答案計算召回率。過濾條件命中 10% 的資料。

**限制。** 合成資料有明顯的群聚，召回率會比真實資料好看。單機測試沒有網路延遲，所有伺服器共用同一組 CPU。

**重跑。** 測試程式都在原始檔套件 `next-gen-s3-evolution-source.tar.gz` 裡。`report/lab/scripts/s3feat.py` 是相容性測試，接受端點與金鑰當參數，可以直接對我們自己的 MinIO **測試環境**執行。它會建立並寫入新的 bucket，不要對正式環境執行。

## 附錄 C　來源清單

共 102 個來源，撰寫期間（2026 年 12 月下旬）都實際打開讀過。日期欄寫「讀取」的，表示頁面沒有標示發布日期，或內容會持續更新。

### C.1 S3 的演進

1. [AWS：S3 二十週年](https://aws.amazon.com/blogs/aws/twenty-years-of-amazon-s3-and-building-whats-next)，2026/3/13 [官方]
2. [AWS：S3 使用手冊異動紀錄](https://docs.aws.amazon.com/AmazonS3/latest/userguide/WhatsNew.md)，2026/12 讀取 [官方]
3. [AWS：強一致性](https://aws.amazon.com/about-aws/whats-new/2020/12/amazon-s3-now-delivers-strong-read-after-write-consistency-automatically-for-all-applications)，2020/12/1 [官方]
4. [AWS：Express One Zone 推出](https://aws.amazon.com/about-aws/whats-new/2023/11/amazon-s3-express-one-zone-storage-class/)，2023/11/28 [官方]
5. [AWS：S3 Express One Zone](https://aws.amazon.com/blogs/aws/up-to-85-price-reductions-for-amazon-s3-express-one-zone)，2025/4/10 [官方]
6. [AWS：RenameObject](https://aws.amazon.com/about-aws/whats-new/2025/06/amazon-s3-express-one-zone-atomic-renaming-objects-api)，2025/6/18 [官方]
7. [AWS：單一物件 50 TB](https://aws.amazon.com/about-aws/whats-new/2025/12/amazon-s3-maximum-object-size-50-tb)，2025/12/2 [官方]
8. [AWS：S3 Files](https://aws.amazon.com/blogs/aws/launching-s3-files-making-s3-buckets-accessible-as-file-systems/)，2026/4/7 [官方]
9. [AWS：物件註記](https://aws.amazon.com/about-aws/whats-new/2026/06/amazon-s3-annotations-business-context)，2026/6/16 [官方]
10. [AWS API：GetPart](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetPart.html)，2026/12 讀取 [官方]
11. [Google：Cloud Storage Rapid](https://cloud.google.com/blog/products/storage-data-transfer/cloud-storage-rapid-turbocharges-object-storage-for-ai-analytics)，2026/5/12 [廠商]
12. [Azure：Turbo 高速層與 Blob over RDMA](https://azure.microsoft.com/en-us/blog/azure-storage-innovations-built-to-evolve-for-ai-cloud-native-and-mission-critical-applications/)，2026/12/9 [廠商]

### C.2 架構與內部設計

13. [Pragmatic Engineer：S3 是怎麼蓋的](https://newsletter.pragmaticengineer.com/p/how-aws-s3-is-built?r=217yeg)，2026/1/21 [獨立]
14. [Andy Warfield：打造一個很大的儲存系統](https://www.allthingsdistributed.com/2023/07/building-and-operating-a-pretty-big-storage-system.html)，2023/7/27 [官方]
15. [dbt 訪談 Andy Warfield](https://roundup.getdbt.com/p/how-amazon-s3-works-w-andy-warfield)，2025/7/20 [官方]
16. [Google：Colossus 長連線協定](https://cloud.google.com/blog/products/storage-data-transfer/how-the-colossus-stateful-protocol-benefits-rapid-storage)，2025/4/10 [官方]
17. [MinIO：分散式設計](https://github.com/minio/minio/blob/master/docs/distributed/DESIGN.md)，2026/12 讀取 [官方]
18. [Ceph：CRUSH](https://github.com/ceph/ceph/blob/main/doc/rados/operations/crush-map.rst)，2026/12 讀取 [官方]
19. [The New Stack：以物件儲存為本的應用](https://thenewstack.io/object-store-apps-cloud-natives-freshest-architecture/)，2025/2/14 [獨立]

### C.3 表格與 catalog

20. [AWS：S3 Tables 推出](https://aws.amazon.com/about-aws/whats-new/2024/12/amazon-s3-tables-apache-iceberg-tables-analytics-workloads/)，2024/12/3 [官方]
21. [AWS：S3 Tables 的 Iceberg REST 端點](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-integrating-open-source.html)，2026/12 讀取 [官方]
22. [AWS API：更新表格的 metadata 位置](https://docs.aws.amazon.com/AmazonS3/latest/API/API_s3Buckets_UpdateTableMetadataLocation.html)，2026/12 讀取 [官方]
23. [AWS：S3 Tables 的自動維護](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-maintenance.html)，2026/12 讀取 [官方]
24. [AWS：合併小檔的效果測試](https://aws.amazon.com/blogs/storage/how-amazon-s3-tables-use-compaction-to-improve-query-performance-by-up-to-3-times)，2024/12/4 [廠商]
25. [AWS：PutRows](https://aws.amazon.com/about-aws/whats-new/2026/11/amazon-s3-tables-direct-streaming-ingestion/)，2026/11/29 [官方]
26. [Apache Iceberg：表格維護](https://github.com/apache/iceberg/blob/main/docs/docs/maintenance.md)，2026/12 讀取 [官方]
27. [InfoQ：Iceberg v4](https://infoq.com/news/2026/11/iceberg-v4-metadata/)，2026/11/20 [新聞]
28. [Apache Polaris](https://github.com/apache/polaris)，2026/12 讀取 [官方]
29. [Lakekeeper](https://github.com/lakekeeper/lakekeeper)，2026/12 讀取 [官方]
30. [Lakekeeper：表格維護與付費版差異](https://github.com/lakekeeper/lakekeeper/blob/main/docs/docs/table-maintenance.md)，2026/12 讀取 [官方]
31. [Project Nessie：Iceberg REST](https://github.com/projectnessie/nessie/blob/main/site/docs/guides/iceberg-rest.md)，2026/12 讀取 [官方]
32. [Apache Gravitino：Iceberg REST](https://github.com/apache/gravitino/blob/main/docs/iceberg-rest-service.md)，2026/12 讀取 [官方]
33. [Apache Gravitino：表格維護服務](https://github.com/apache/gravitino/blob/main/docs/table-maintenance-service/optimizer.md)，2026/12 讀取 [官方]
34. [Apache Amoro（孵化中）](https://github.com/apache/amoro)，2026/12 讀取 [官方]
35. [SeaweedFS：Iceberg 表格維護](https://github.com/seaweedfs/seaweedfs/wiki/Iceberg-Table-Maintenance)，2026/12 讀取 [官方]
36. [RustFS 1.1.0：S3 Tables 支援表](https://github.com/rustfs/rustfs/blob/1.1.0/docs/architecture/s3-tables-support-matrix.md)，2026/12 讀取 [官方]
37. [Delta Lake：儲存設定](https://github.com/delta-io/delta/blob/master/docs/src/content/docs/delta-storage.mdx)，2026/12 讀取 [官方]
38. [ClickHouse 異動紀錄](https://github.com/ClickHouse/ClickHouse/blob/master/CHANGELOG.md)，2026/12 讀取 [官方]
39. [Trino：Iceberg connector](https://trino.io/docs/current/connector/iceberg.html)，2026/12 讀取 [官方]
40. [Trino：檔案系統快取](https://trino.io/docs/current/object-storage/file-system-cache.html)，2026/12 讀取 [官方]

### C.4 向量與檔案格式

41. [AWS：S3 Vectors 正式版](https://aws.amazon.com/blogs/aws/amazon-s3-vectors-now-generally-available-with-increased-scale-and-performance)，2025/12/2 [官方]
42. [AWS：S3 Vectors 使用手冊](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-vectors.html)，2026/12 讀取 [官方]
43. [AWS：S3 Vectors 規格與限制](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-vectors-limitations.html)，2026/12 讀取 [官方]
44. [AWS：S3 Vectors 混合搜尋](https://aws.amazon.com/about-aws/whats-new/2026/11/s3-vectors-hybrid-search)，2026/11/16 [官方]
45. [SeaweedFS：S3 Vectors 效能](https://github.com/seaweedfs/seaweedfs/wiki/S3-Vector-Bucket-Performance)，2026/12 讀取 [官方]
46. [RustFS 1.1.0：S3 Vectors 支援表](https://github.com/rustfs/rustfs/blob/1.1.0/docs/architecture/s3-vectors-support-matrix.md)，2026/12 讀取 [官方]
47. [Ceph：S3 Vectors（開發版）](https://github.com/ceph/ceph/blob/main/doc/radosgw/s3vectors.rst)，2026/12 讀取 [官方]
48. [Lance](https://github.com/lance-format/lance)，2026/12 讀取 [官方]
49. [Lance：物件儲存設定](https://github.com/lance-format/lance/blob/main/docs/src/guide/object_store.md)，2026/12 讀取 [官方]
50. [Milvus 3.0 發表](https://milvus.io/blog/announcing-milvus-3-lake-native-vector-search-and-a-more-powerful-retrieval-engine.md)，2026/7/27 [官方]
51. [LanceDB：開源版與企業版比較](https://docs.lancedb.com/enterprise/v1-17-0/basics/embedded-vs-enterprise.md)，2026/12 讀取 [官方]
52. [Alex Merced：檔案格式的復興](https://amdatalakehouse.substack.com/p/the-file-format-renaissance-parquet)，2026/7/27 [獨立]
53. [Vortex](https://github.com/vortex-data/vortex)，2026/12 讀取 [官方]
54. [Trino issue 9359：寫出 Parquet 頁面索引](https://github.com/trinodb/trino/issues/9359)，2026/12 讀取 [官方]
55. [Trino 484 版本說明](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/release/release-484.md)，2026/10/15 [官方]
56. [SemiFA：半導體失效分析用 DINOv2 向量](https://arxiv.org/abs/2604.13236)，2026/4 [學術]
57. [由向量反推原文（EMNLP 2023）](https://aclanthology.org/2023.emnlp-main.765)，2023/12 [學術]
58. [DRAG：由視覺特徵重建影像（ICML 2025）](https://arxiv.org/html/2509.11724v1)，2025/9 [學術]

### C.5 免費開源的物件儲存

59. [MinIO 社群版：上限表](https://github.com/minio/minio/blob/7aac2a2c5b7c882e68c1ce017d8256be2feea27f/docs/minio-limits.md)，2026/2 [官方]
60. [MinIO：AIStor 與 MemKV 架構指南（付費產品）](https://www.min.io/blog/the-complete-gpu-storage-stack-aistor-memkv-architecture-guide)，2026/8/17 [廠商]
61. [SeaweedFS README](https://github.com/seaweedfs/seaweedfs)，2026/12 讀取 [官方]
62. [SeaweedFS：開源版與企業版比較](https://seaweedfs.com/docs/comparison/)，2026/12 讀取 [廠商]
63. [VersityGW](https://github.com/versity/versitygw)，2026/12 讀取 [官方]
64. [Ceph 21（Umbrella）版本說明](https://github.com/ceph/ceph/blob/main/doc/releases/umbrella.rst)，2026/12 讀取 [官方]
65. [Infomaniak：大規模 Ceph 的故障處理（Ceph Days Zürich）](https://www.ceph.io/assets/pdfs/events/2026/cd-zurich/8_Automating_Ceph_Failure_Response_Scale.pdf)，2026/10/14 [獨立]
66. [合合信息：SeaweedFS、JuiceFS 與 BeeGFS](https://juicefs.com/en/blog/user-stories/artificial-intelligence-model-training-unified-storage-solution)，2025/7 [獨立]
67. [SmartMore：工業 AI 訓練的儲存選型](https://juicefs.com/en/blog/user-stories/ai-training-storage-selection-seaweedfs-juicefs)，2023/12/14 [獨立]
68. [Garage：已知問題](https://github.com/deuxfleurs-org/garage/blob/main-v2/doc/book/reference-manual/known-issues.md)，2026/12 讀取 [官方]
69. [AIStore：總覽](https://github.com/NVIDIA/aistore/blob/main/docs/overview.md)，2026/12 讀取 [官方]
70. [AIStore：S3 相容性](https://github.com/NVIDIA/aistore/blob/main/docs/s3compat.md)，2026/12 讀取 [官方]
71. [Alluxio：版本比較](https://alluxio.io/editions)，2026/12 讀取 [廠商]
72. [NVIDIA RAG Blueprint 版本說明](https://github.com/NVIDIA-AI-Blueprints/rag/blob/main/docs/release-notes.md)，2026/12 讀取 [官方]
73. [Kubeflow 安裝文件](https://github.com/kubeflow/manifests/blob/master/README.md)，2026/12 讀取 [官方]
74. [MLflow 範例部署設定](https://github.com/mlflow/mlflow/blob/master/docker-compose/docker-compose.yml)，2026/12 讀取 [官方]
75. [Milvus 範例部署設定](https://github.com/milvus-io/milvus/blob/master/deployments/docker/standalone/docker-compose.yml)，2026/12 讀取 [官方]

### C.6 檔案介面與以 S3 為磁碟的軟體

76. [Mountpoint for Amazon S3](https://github.com/awslabs/mountpoint-s3)，2026/12 讀取 [官方]
77. [JuiceFS](https://github.com/juicedata/juicefs)，2026/12 讀取 [官方]
78. [JuiceFS：與 3FS 比較（含版本差異）](https://github.com/juicedata/juicefs/blob/main/docs/en/introduction/comparison/juicefs_vs_3fs.md)，2026/12 讀取 [官方]
79. [CubeFS](https://github.com/cubefs/cubefs)，2026/12 讀取 [官方]
80. [ZeroFS](https://github.com/Barre/ZeroFS)，2026/12 讀取 [官方]
81. [SlateDB](https://github.com/slatedb/slatedb)，2026/12 讀取 [官方]
82. [AutoMQ](https://github.com/AutoMQ/automq)，2026/12 讀取 [官方]
83. [Aiven：KIP-1150 通過](https://aiven.io/blog/kip-1150-accepted-and-the-road-ahead)，2026/3/12 [廠商]
84. [Grafana Loki：架構](https://github.com/grafana/loki/blob/main/docs/sources/get-started/architecture.md)，2026/12 讀取 [官方]
85. [Grafana Tempo](https://github.com/grafana/tempo)，2026/12 讀取 [官方]
86. [Thanos](https://github.com/thanos-io/thanos)，2026/12 讀取 [官方]

### C.7 AI 訓練與推論

87. [Model Streamer](https://github.com/run-ai/runai-model-streamer/blob/master/README.md)，2026/12 讀取 [官方]
88. [Model Streamer：效能測試](https://github.com/run-ai/runai-model-streamer/blob/master/docs/src/benchmarks.md)，2026/12 讀取 [廠商]
89. [vLLM：分層 KV cache](https://vllm.ai/blog/2026-09-10-tiered-kv-offloading)，2026/9/10 [官方]
90. [Dell：KV cache 與 S3 over RDMA](https://www.dell.com/en-us/blog/kv-cache-offload-to-object-storage-gpu-direct-and-upstream/)，2026/8/19 [廠商]
91. [Red Hat：分層 KV cache 實測](https://developers.redhat.com/articles/2026/11/02/benchmarking-tiered-kv-cache-offloading-h100-gpus-openshift-ai-3-5)，2026/11/2 [廠商]
92. [DeepSeek 3FS 論文](https://github.com/deepseek-ai/3FS/blob/vnext/docs/3fs_paper.pdf)，2026/12/18 [官方]
93. [LMCache 0.5.6：漏洞修補](https://blog.lmcache.ai/en/2026/10/20/lmcache-v0-5-6-release/)，2026/10/20 [官方]
94. [深度學習資料管線的瓶頸分析](https://arxiv.org/abs/2611.37532)，2026/11 [學術]

### C.8 RDMA

95. [SNIA：Accelerated Object I/O 進度](https://www.snia.org/sites/default/files/2026-04/SNIA-SDCAI26-Goldschmidt-Mether-Update-Accelerated-Object-Storage_0.pdf)，2026/4 [獨立]
96. [NVIDIA：cuObject](https://developer.nvidia.com/blog/expanding-ai-storage-access-with-nvidia-cuobject-and-the-nvidia-scada-server-sdk)，2026/9/30 [廠商]
97. [RustFS：S3 over RDMA](https://github.com/rustfs/rustfs/blob/main/docs/operations/nixl-s3-over-rdma.md)，2026/12 讀取 [官方]
98. [VersityGW：S3 over RDMA](https://github.com/versity/versitygw/wiki/S3-RDMA)，2026/12 讀取 [官方]
99. [Ceph：S3 over RDMA（實驗性）](https://docs.ceph.com/en/latest/radosgw/s3rdma/)，2026/12 讀取 [官方]
100. [NVIDIA NIXL：S3 後端](https://docs.nvidia.com/nixl/user-guide/backend-selection/obj.md)，2026/12 讀取 [官方]

### C.9 資安

101. [CVE-2026-24270（AIStore）](https://github.com/CVEProject/cvelistV5/blob/main/cves/2026/24xxx/CVE-2026-24270.json)，2026/7/1 [官方]
102. [CVE-2026-65175（AIStore）](https://github.com/CVEProject/cvelistV5/blob/main/cves/2026/65xxx/CVE-2026-65175.json)，2026/11/24 [官方]
