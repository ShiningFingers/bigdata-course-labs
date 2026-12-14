# 期末综合实验：基于 KYC 业务数据的 Spark 批处理计算、Kafka 结果订阅与大屏可视化

《大数据系统基础》期末综合实验（报告编号：实验11），单人独立完成。把课程中分散学习的 HDFS 分布式存储、Hive 数据仓库、Spark 并行计算、Kafka 消息系统和数据可视化串成一条可运行、可验证、可讲解的完整链路。

配套学习笔记：[期末综合实验_KYC尽调大数据分析_学习笔记](../学习笔记/期末综合实验_KYC尽调大数据分析_学习笔记.md)（按复现顺序整理的命令、结果解读、排错记录与答辩要点）。

## 项目背景与目标

KYC（Know Your Customer，客户身份核验）是金融行业开户环节的必做尽调动作，每次核验会产生证件文档核验与人脸核验两组记录。本实验以真实的 KYC 业务数据为对象，完成"数据存储—分布式计算—结果分发—可视化展示"四层实现：

1. 掌握从数据集获取、清洗抽样、上传 HDFS、建立 Hive 外部表到用 Spark 完成批处理计算的完整流程；
2. 理解大数据系统中各层的职责边界与耦合方式；
3. 掌握用 Kafka 主题作为计算结果数据源、由下游程序真实订阅消费的实现方法；
4. 针对数据集字段属性提出统计需求，并把结果用多种图形整合到一个大屏网页中；
5. 对每一层做行数与分组计数的回算校验，使推理过程与结果相互对应。

| 组件 | 版本 |
| --- | --- |
| Hadoop（HDFS + YARN，伪分布） | 3.4.2 |
| Hive | 4.0.1 |
| Spark | 3.5.9 |
| JDK | 11.0.2 |
| Kafka / Zookeeper | 2.11-2.0.0（单机） |
| Python（大屏后端，仅标准库） | 3.12.3 |
| MySQL 驱动 | mysql-connector-j-8.0.33.jar |

运行环境为个人笔记本上的 Linux 虚拟机（主机名 lhy，用户 suzuha），数据预处理在 Windows 宿主机用 pandas 完成。

## 数据来源与字段说明

### 数据来源

KYC 业务公开数据集，下载自阿里云天池公开数据集（数据集编号 93260，名称 Recruitment test），为伦敦金融行业初创公司的 KYC 业务测试数据集。按数据集说明仅可用于课程学习与科研场景，禁止商业用途。数据覆盖 2017-05-23 至 2017-10-31 的全量业务数据，由两份 CSV 组成：

| 文件 | 内容 | 原始规模 |
| --- | --- | --- |
| `doc_reports.csv` | 证件文档核验记录表 | 176404 行 |
| `facial_similarity_reports.csv` | 人脸相似度核验记录表 | 176404 行 |
| `kyc_sample.csv` | 预处理后的实验样本（合并、清洗、等距抽样，无表头） | 30000 行 × 26 列 |
| `kyc_columns.txt` | 26 列字段名清单 | 1 行 |

预处理步骤（Windows 宿主机，Anaconda Python + pandas，报告中脚本记为 `one.py`）：

1. 两份 CSV 各 176404 条记录；
2. 以 `user_id + attempt_id` 作为联合键内连接，得到 176403 行（存在只出现在单份文件中的记录）；
3. 删除 `face_result` 为空的 1 条记录，得到 176402 行；
4. 解析 `properties` 字段拆出 `gender`、`nationality`、`document_type`，对时间戳截取日期部分派生 `event_date`，最终形成 26 个字段；
5. 使用 `linspace` 等距抽样 30000 行，输出无表头 CSV（`kyc_sample.csv`）与字段清单（`kyc_columns.txt`）。

### 字段说明

`kyc_wide` 表 26 列全部声明为 `string`：`user_id`、`attempt_id` 是哈希串，其余多为枚举值，统一按字符串读入最不易解析失败，统计时无需类型转换。字段顺序以 [kyc_columns.txt](data/kyc_columns.txt) 为准：

| # | 字段 | 说明 |
| --- | --- | --- |
| 1 | user_id | 用户标识 |
| 2 | doc_result | 证件文档核验结论（clear / consider） |
| 3 | doc_visual_auth | 证件视觉认证结果 |
| 4 | image_integrity_result | 证件图像完整性结果 |
| 5 | face_detection_result | 人脸检测结果 |
| 6 | image_quality_result | 图像质量结果 |
| 7 | doc_created_at | 证件核验时间 |
| 8 | supported_document_result | 证件类型支持性结果 |
| 9 | conclusive_document_quality_result | 证件质量最终判定 |
| 10 | colour_picture_result | 彩色照片结果 |
| 11 | data_validation_result | 数据校验结果 |
| 12 | data_consistency_result | 数据一致性结果 |
| 13 | data_comparison_result | 数据比对结果 |
| 14 | attempt_id | 核验尝试标识 |
| 15 | police_record_result | 警务记录核验结果 |
| 16 | compromised_document_result | 证件失窃/泄露核验结果 |
| 17 | doc_sub_result | 证件核验子结果 |
| 18 | face_result | 人脸核验结论（clear / consider） |
| 19 | face_comparison_result | 人脸比对结果 |
| 20 | face_created_at | 人脸核验时间 |
| 21 | facial_image_integrity_result | 人脸图像完整性结果 |
| 22 | face_visual_auth | 人脸视觉认证结果 |
| 23 | gender | 性别（由 properties 解析） |
| 24 | nationality | 国籍（由 properties 解析） |
| 25 | document_type | 证件类型（由 properties 解析） |
| 26 | event_date | 事件日期（由时间戳截取日期派生，原始数据集无此字段） |

本次统计任务主要用到 `event_date`、`document_type`、`doc_result`、`face_result` 四个字段。

### 原始 CSV 为什么没有入库

- 体积大：`doc_reports.csv` 约 46 MB、`facial_similarity_reports.csv` 约 20 MB，抽样样本 `kyc_sample.csv` 也有约 6.6 MB（6,924,758 B）。仓库以报告与源码为主，不适合承载数据文件。
- 属业务数据：两份原始表是逐条用户级核验记录（含哈希化的用户/尝试标识与核验明细），仅适合本地课程实验使用，不宜随公开仓库分发。

因此仓库只保留字段清单 `data/kyc_columns.txt`，`.gitignore` 中也显式排除了 `data/*.csv` 与 `*.zip`。如需完整复现，获取方式如下：

1. 到阿里云天池数据集页（编号 93260）下载上述两份 CSV；
2. 按上面 5 步预处理生成 `kyc_sample.csv`（30000 行、26 列、无表头）与 `kyc_columns.txt`；
3. 将 `kyc_sample.csv` 上传到 HDFS 的 `/kyc/data/`。

## 处理流程与结果

完整数据流（各环节均可独立验证）：

```
两份原始 CSV
  └─ pandas 合并 → 清洗 → 等距抽样 30000 行
      └─ kyc_sample.csv（26 列，无表头）
          └─ hadoop fs -put → HDFS: /kyc/data/kyc_sample.csv
              └─ CREATE EXTERNAL TABLE kyc_wide ... LOCATION '/kyc/data'
                  └─ SparkSession.enableHiveSupport() 直连 metastore
                      └─ Spark SQL 4 条聚合 SQL
                          └─ ~/kyc_out/{daily,doc_type,doc_result,face_result}/part-*.json
                              └─ feed_topics.sh 一行一条灌入 Kafka 4 个主题
                                  └─ server.py 真实订阅 → /api/data
                                      └─ index.html 大屏：折线图 + 饼图 + 分组柱状图
```

统计任务与产出：

| 任务 | 需求 | 依据字段 | 结果 | 行数 | Kafka 主题 | 图形 |
| --- | --- | --- | --- | --- | --- | --- |
| 任务 1 | 每日业务量趋势 | event_date | 按日期分组计数并排序 | 160 | kyc_daily | 折线图 |
| 任务 2 | 证件类型分布 | document_type（NULL 与空串归并为"未填写"） | 分组计数，按数量降序 | 8 | kyc_doc_type | 饼图 |
| 任务 3 | 文档审核与人脸核验结果对比 | doc_result、face_result | 分别分组计数，两组并列 | 2 + 2 | kyc_doc_result、kyc_face_result | 分组柱状图 |

校验结果：

- HDFS：`/kyc/data` 下只有 1 个数据文件，`wc -l` 为 30000；
- Hive：`SELECT COUNT(*) FROM kyc_wide` 返回 30000，查询被转换为 1 Map 1 Reduce 的 MapReduce 作业并 SUCCESS（日志见 [hive_count.log](logs/hive_count.log)）；
- Spark：四组结果 `agg(sum("cnt"))` 校验合计均为 30000，即 `daily` 160 行、`doc_type` 8 行、`doc_result` 2 行、`face_result` 2 行，`cnt` 合计 30000（日志见 [spark_submit.log](logs/spark_submit.log)）：

```
>>> doc_result 行数=2 cnt合计=30000
>>> face_result 行数=2 cnt合计=30000
>>> daily 行数=160 cnt合计=30000
>>> doc_type 行数=8 cnt合计=30000
```

结果取值：`doc_result` 为 consider 7434 / clear 22566，`face_result` 为 consider 1876 / clear 28124；证件类型 8 类为身份证 9566、驾驶证 8448、护照 7088、未填写 4405、居留许可 487、选民证 3、工作许可 2、税号 1；每日趋势覆盖 2017-05-23 至 2017-10-31 共 160 天。

## 目录说明

```
期末综合实验/
├── 期末综合实验_KYC尽调大数据分析_20242093刘浩宇.docx   # 报告终版
├── README.md                                          # 本文件
├── 复现说明.txt                                        # 逐步复现命令（按报告附录 B 整理）
├── kyc-spark-demo-1.0-SNAPSHOT.jar                    # 已打包的 Spark 作业 jar
├── spark/                                             # Maven 工程源码
│   ├── pom.xml                                        # spark-sql / spark-hive 3.5.9，provided
│   ├── .gitignore
│   └── src/main/java/com/lhy/kyc/KycAnalysis.java     # 主类 com.lhy.kyc.KycAnalysis
├── kyc_dashboard/                                     # 大屏
│   ├── feed_topics.sh                                 # 建 4 个主题并灌入结果（只跑一次）
│   ├── server.py                                      # 标准库 HTTPServer + Kafka 订阅
│   └── index.html                                     # 单页三图大屏
├── logs/                                              # 运行留档
│   ├── hive_count.log                                 # Hive COUNT(*) 的 MapReduce 日志
│   └── spark_submit.log                               # spark-submit 提交与四组校验输出
├── data/
│   └── kyc_columns.txt                                # 26 列字段清单
└── kyc_out/                                           # Spark 结果留档（每个目录 1 个 part-*.json）
    ├── daily/  ├── doc_type/  ├── doc_result/  └── face_result/
```

## 编译与提交

前置条件：Hadoop、Hive、Spark、Kafka 均已启动；`mysql-connector-j-8.0.33.jar` 已放入 `$SPARK_HOME/jars`；`hive-site.xml` 位于 `/usr/local/hive-4.0.1/conf/`；HDFS 中已有 `/kyc/data/kyc_sample.csv`，Hive 外部表 `kyc_wide` 已建好（建表 DDL 见 [复现说明.txt](复现说明.txt) 步骤 2）。

```bash
# 1. 从源码打包（产物 target/kyc-spark-demo-1.0-SNAPSHOT.jar）
cd ~/kyc_project/spark
mvn clean package

# 2. 提交批处理作业（未配置 spark.master 时用 local[*]）
cd ~/kyc_project
spark-submit --master local[*] --class com.lhy.kyc.KycAnalysis kyc-spark-demo-1.0-SNAPSHOT.jar
```

说明：程序输出路径为 `file:///home/suzuha/kyc_out`，是虚拟机本地文件系统而非 HDFS，不要用 `hdfs dfs -get` 取结果；四个结果 DataFrame 均以 `coalesce(1).write().format("json").mode("overwrite")` 落盘。

## 大屏启动

```bash
# 1. 启动 Zookeeper 与 Kafka（Kafka 2.11-2.0.0 目录下）
nohup bin/zookeeper-server-start.sh config/zookeeper.properties > ~/zk.log 2>&1 &
nohup bin/kafka-server-start.sh config/server.properties > ~/kafka.log 2>&1 &

# 2. 建主题并灌入结果，只执行一次；重复执行会让 kyc_daily 从 160 变 320
cd ~/kyc_dashboard
./feed_topics.sh

# 3. 启动大屏后端（终端需保持打开）
python3 server.py
# 首次取数 {'daily': 160, 'doc_type': 8, 'doc_result': 2, 'face_result': 2}
# 大屏地址: http://localhost:8000
```

浏览器访问 `http://localhost:8000` 即可看到同屏三张图；接口校验：

```bash
python3 -c "import urllib.request as u,json; d=json.load(u.urlopen('http://localhost:8000/api/data'))['data']; print({k:len(v) for k,v in d.items()})"
# {'daily': 160, 'doc_type': 8, 'doc_result': 2, 'face_result': 2}
```

`server.py` 只用 Python 标准库，通过调用 Kafka 自带的 `kafka-console-consumer.sh` 顺序订阅 4 个主题（真实订阅，不是读本地文件），后台每 15 秒重新取数，前端每 5 秒轮询 `/api/data`。

## 结果文件说明

`kyc_out/` 保留的是作业实际运行产出的结果文件，每个目录只有 1 个 `part-*.json`，一行一条 JSON：

| 目录 | 内容 | 行数 | 样例 |
| --- | --- | --- | --- |
| `daily/` | 每日业务量 | 160 | `{"event_date":"2017-05-23","cnt":18}` |
| `doc_type/` | 证件类型分布 | 8 | `{"doc_type":"national_identity_card","cnt":9566}` |
| `doc_result/` | 文档审核结果分布 | 2 | `{"result":"consider","cnt":7434}` |
| `face_result/` | 人脸核验结果分布 | 2 | `{"result":"consider","cnt":1876}` |

Spark 输出目录中的 `_SUCCESS` 标记文件与 `.crc` 校验文件未入库（`.gitignore` 已排除 `*.crc`），目录名与 `part-*.json` 文件名保持原样以便核对。完整的操作命令、常见问题（NameNode 安全模式、JDBC 驱动缺失、Kafka 2.0.0 参数差异等）见 [复现说明.txt](复现说明.txt)，实验设计与调试记录见[报告](期末综合实验_KYC尽调大数据分析_20242093刘浩宇.docx)。
