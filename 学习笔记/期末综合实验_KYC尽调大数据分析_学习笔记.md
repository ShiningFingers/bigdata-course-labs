# 期末综合实验：KYC 尽调大数据分析 —— 学习笔记

## 1. 一句话说明这个期末在做什么

把一份 3 万行、26 列的 KYC 业务样本从 `hadoop fs -put` 送进 HDFS，用 Hive 外部表 `kyc_wide` 声明结构，再用一个 Spark 作业跑**四条聚合 SQL**（daily 160 / doc_type 8 / doc_result 2 / face_result 2，`cnt` 合计均为 30000），结果落成 JSON 后灌入 **Kafka 四个主题**，由 Python 标准库服务真实订阅并输出 `/api/data`，最后在**一个网页**里同屏画出折线图、饼图、分组柱状图。

## 2. 项目定位与业务场景

**KYC（Know Your Customer，客户身份核验）**是金融行业开户环节的必做尽调动作。一次核验会同时产生两组记录：**证件文档核验**与**人脸核验**，字段里各有自己的结果结论（`doc_result` / `face_result`，取值 `clear` / `consider`）。所以这份数据的天然统计视角就是三个：**时间趋势、结构占比、两组结果对比**——这也正是本项目的 3 个任务需求。

课程对这个综合实验的硬指标（报告 1.2 节逐条抄录）与本项目的落点：

| 要求 | 本项目做法 | 证据位置 |
|---|---|---|
| 数据集网络下载、各组不重复 | 天池公开数据集（编号 93260，Recruitment test），独立选用 | 报告 3.1 节 |
| 至少提出 3 个任务需求 | 每日趋势 / 证件类型分布 / 两组审核结果对比 | 报告 3.2 节 |
| 数据上传 HDFS、**路径明确** | `/kyc/data/kyc_sample.csv`，目录下只放这一个数据文件 | 报告 3.3 节 |
| 导入 HBase 或 Hive | 选 Hive，外部表 `kyc_wide` 指向 `/kyc/data` | 报告 3.4 节 |
| 用 Hive/Spark 编程完成计算 | Spark SQL 批处理 + Hive 侧 `COUNT(*)` 交叉复核 | 报告 3.5 节 |
| 结果流入 Kafka（可选） | 4 个业务主题，一行一条 JSON | 报告 3.6 节 |
| 订阅 Kafka 并做大屏（可选） | Python 服务真实订阅，单页三图 | 报告 3.7 节 |

**本项目在"完整度"里属于哪一档，必须如实说**（报告 5.3 节）：结果出口侧用了 Kafka，计算与展示真正解耦；但**数据入口仍是手动上传 HDFS**，Spark 从 Hive 表读数据而非从 Kafka 读，也没有引入 Spark Streaming。所以是**结果端自动耦合的半程方案**，不能吹成全链路高等级流程。

为什么不做流处理：数据集是**有界静态文件**，批处理能得到确定、可复核的结果；流处理要额外引入 DStream、微批间隔与 Kafka 整合依赖，与数据形态不匹配（报告 2.4 节）。

## 3. 环境与版本

| 组件 | 版本 / 位置 | 本次用途 |
|---|---|---|
| JDK | 11.0.2，`/usr/local/jdk-11.0.2` | Hadoop / Hive / Spark 运行基础 |
| Hadoop | 3.4.2，`/usr/local/hadoop-3.4.2` | HDFS 存储 + YARN，伪分布 |
| Hive | 4.0.1，`/usr/local/hive-4.0.1` | 外部表 `kyc_wide`；beeline 连 `jdbc:hive2://localhost:10000` |
| MySQL + 驱动 | `mysql-connector-j-8.0.33.jar` | Hive 元数据库；已从 `$HIVE_HOME/lib` 同步到 `$SPARK_HOME/jars` |
| Spark | 3.5.9，`/usr/local/spark-3.5.9-bin-hadoop3` | Spark SQL 批处理计算 |
| Kafka | `kafka_2.11-2.0.0`，`~/kafka_2.11-2.0.0` | 结果流入与下游订阅 |
| Zookeeper | Kafka 自带，`localhost:2181` | Kafka 元数据协调 |
| Python | 3.12.3（仅标准库） | `server.py` 订阅服务与接口验证 |
| 前端 | 原生 HTML + JavaScript | `index.html` 绘三图，无第三方库 |

硬件与预处理环境（报告 2.1 节）：个人笔记本上的 **Ubuntu 虚拟机**，主机名 `lhy`、用户 `suzuha`，内存 **4 GB**（需同时承载 HDFS、YARN、Hive、Zookeeper、Kafka）；数据预处理在 **Windows 宿主机**用 Anaconda Python + pandas（脚本 `one.py`）完成；大屏用 Firefox 打开。

**关键路径与端口**：

| 类别 | 名称 | 取值 |
|---|---|---|
| 数据 | HDFS 路径 | `/kyc/data/kyc_sample.csv`（目录 `/kyc/data`） |
| 配置 | Hive 配置 | `/usr/local/hive-4.0.1/conf/hive-site.xml` |
| 结果 | Spark 输出 | `file:///home/suzuha/kyc_out`（**本地文件系统，不是 HDFS**） |
| 产物 | 作业 jar | `kyc-spark-demo-1.0-SNAPSHOT.jar` |
| 大屏 | 目录 / 服务 | `~/kyc_dashboard` / `http://localhost:8000` |
| 服务 | HiveServer2 | `jdbc:hive2://localhost:10000` |
| 服务 | Kafka / ZK | `localhost:9092` / `localhost:2181` |
| Web UI | Spark 应用页 | 4040（日志中 `Start Jetty 0.0.0.0:4040`） |
| 主类 | Spark 入口 | `com.lhy.kyc.KycAnalysis` |

**前置条件**：
- Hadoop、Hive、Spark、Kafka 均已安装并启动；Hive 元数据库 MySQL 已启动
- `mysql-connector-j-8.0.33.jar` 已放进 `$SPARK_HOME/jars`，否则 Spark 连 metastore 会报找不到驱动
- 已生成 `kyc_sample.csv`（30000 行、26 列、无表头）与 `kyc_columns.txt`
- 若从源码重打包：`cd ~/kyc_project/spark && mvn clean package`，产物在 `target/`

## 4. 数据与字段

### 4.1 数据来源与预处理

天池公开数据集（编号 93260，名称 Recruitment test），伦敦金融行业初创公司的 KYC 业务测试数据，仅可用于课程学习与科研，禁止商业用途。覆盖 **2017-05-23 至 2017-10-31** 的全量业务数据，两份 CSV 各自 **176404 行**。

预处理 5 步（Windows 宿主机，pandas，脚本 `one.py`）：

1. 两份 CSV 各 176404 条；
2. 以 `user_id + attempt_id` 联合键**内连接**，得 **176403** 行（有记录只出现在单份文件里，匹配不上）；
3. 删除 `face_result` 为空的 1 条，得 **176402** 行；
4. 解析 `properties` 拆出 `gender`、`nationality`、`document_type`，对时间戳截取日期派生 `event_date`，最终 **26 个字段**；
5. 用 `linspace` **等距抽样 30000 行**，输出无表头 `kyc_sample.csv` 与字段清单 `kyc_columns.txt`。

脚本实际输出：

```
merge后行数： 176403
清洗后行数： 176402
样本量： 30000
全时段： 2017-05-23 15:13:02 ~ 2017-10-31 23:54:24
样本首尾日期： 2017-05-23 ~ 2017-10-31
```

> 注：`event_date` 是派生字段，原始数据集里没有。抽样脚本 `one.py` 的完整代码（原文未说明），报告只给了步骤与上面这段输出。

样本文件 **6,924,758 B**（HDFS `ls -h` 显示约 **6.6 M**）。两份原始 CSV 与样本 CSV 都**不入仓库**（体积 + 业务数据性质），仓库只保留 [kyc_columns.txt](file:///D:/cxdownload/bigdata-course-labs/%E6%9C%9F%E6%9C%AB%E7%BB%BC%E5%90%88%E5%AE%9E%E9%AA%8C/data/kyc_columns.txt)。

### 4.2 26 个字段

26 列**全部声明为 `string`** 是刻意的：`user_id`、`attempt_id` 是哈希串，其余多为枚举值，统一按字符串读入最不容易解析失败，统计时也不需要类型转换。

| # | 字段 | 说明 | # | 字段 | 说明 |
|---|---|---|---|---|---|
| 1 | user_id | 用户标识 | 14 | attempt_id | 核验尝试标识 |
| 2 | doc_result | 文档核验结论（clear/consider） | 15 | police_record_result | 警务记录结果 |
| 3 | doc_visual_auth | 证件视觉认证 | 16 | compromised_document_result | 证件失窃/泄露核验 |
| 4 | image_integrity_result | 证件图像完整性 | 17 | doc_sub_result | 证件子结果 |
| 5 | face_detection_result | 人脸检测结果 | 18 | face_result | 人脸核验结论（clear/consider） |
| 6 | image_quality_result | 图像质量 | 19 | face_comparison_result | 人脸比对结果 |
| 7 | doc_created_at | 证件核验时间 | 20 | face_created_at | 人脸核验时间 |
| 8 | supported_document_result | 证件类型支持性 | 21 | facial_image_integrity_result | 人脸图像完整性 |
| 9 | conclusive_document_quality_result | 证件质量最终判定 | 22 | face_visual_auth | 人脸视觉认证 |
| 10 | colour_picture_result | 彩色照片结果 | 23 | gender | 性别（properties 解析） |
| 11 | data_validation_result | 数据校验结果 | 24 | nationality | 国籍（properties 解析） |
| 12 | data_consistency_result | 数据一致性 | 25 | document_type | 证件类型（properties 解析） |
| 13 | data_comparison_result | 数据比对结果 | 26 | event_date | 事件日期（时间戳派生） |

本次 3 个任务只用到 **`event_date`、`document_type`、`doc_result`、`face_result`** 四个字段。字段顺序以 `kyc_columns.txt` 为准（一行 26 个名字，逗号分隔）。

## 5. Hive 建宽表（30000 行）

### Step 1：上传到 HDFS 并校验

```bash
# 启动 HDFS 与 YARN
start-dfs.sh
start-yarn.sh

# 建目录并上传完整样本
hadoop fs -mkdir -p /kyc/data
hadoop fs -put -f ~/kyc_project/data/kyc_sample.csv /kyc/data/

# 校验：目录下只应有 1 个数据文件，行数 30000
hadoop fs -ls -h /kyc/data
hadoop fs -cat /kyc/data/kyc_sample.csv | wc -l
```

- 干什么：把抽样样本放进分布式文件系统，并立刻用 `ls -h` 看体积、`wc -l` 数行数。
- 预期：`ls` 显示 `kyc_sample.csv` 约 **6.6 M**；`wc -l` 输出 **30000**。
- 为什么默认用 `-put -f`：首次上传的是**末尾被截断的残本**（2,080,768 B，约 2.0 MB，9216 行），覆盖上传时必须 `-f` 强制覆盖，否则 `put` 会因目标已存在而失败。
- ⚠️ **不要把 `kyc_columns.txt` 传进这个目录**：外部表按 `LOCATION` 读**整个目录**，多一个非数据文件就会被当成一条记录，`COUNT(*)` 直接偏大。
- 路径写法差异：复现说明按 `~/kyc_project/data/` 组织；报告附录 B 写的是 `~/data/kyc_sample.csv`。以实际解压位置为准。

### Step 2：启动 Hive 服务并进 beeline

```bash
nohup hive --service metastore > /tmp/metastore.log 2>&1 &
nohup hiveserver2 > /tmp/hiveserver2.log 2>&1 &
sleep 20   # 等端口就绪，避免 beeline 报 Connection refused

/usr/local/hive-4.0.1/bin/beeline -u jdbc:hive2://localhost:10000 -n suzuha
```

- 干什么：metastore 提供元数据服务，HiveServer2 提供 JDBC 入口，两者都后台起、日志写 `/tmp` 便于排错。
- 预期：`jps` 里能看到两个 `RunJar`，分别对应 metastore 与 hiveserver2。
- 为什么要 `sleep 20`：HiveServer2 起得慢，立刻连会 `Connection refused`。

### Step 3：建外部表 kyc_wide

```sql
CREATE EXTERNAL TABLE kyc_wide (
  user_id string, doc_result string, doc_visual_auth string,
  image_integrity_result string, face_detection_result string,
  image_quality_result string, doc_created_at string,
  supported_document_result string, conclusive_document_quality_result string,
  colour_picture_result string, data_validation_result string,
  data_consistency_result string, data_comparison_result string,
  attempt_id string, police_record_result string,
  compromised_document_result string, doc_sub_result string,
  face_result string, face_comparison_result string, face_created_at string,
  facial_image_integrity_result string, face_visual_auth string,
  gender string, nationality string, document_type string, event_date string
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/kyc/data';
```

三个要点（报告 3.4 节）：

- **`FIELDS TERMINATED BY ','` 必须与源 CSV 的分隔符一致**，写错不会报错，只会让整行被当成一个字段、后续全串位。
- **`STORED AS TEXTFILE`** 对应纯文本数据。
- **`EXTERNAL` + `LOCATION`**：Hive 只记录数据在哪，不搬移数据。所以后面覆盖上传完整 CSV 后，**不用重建表、不用 `LOAD DATA`**，直接重查就行。这也是答辩被问"数据到底存在哪"的正面答案。

### Step 4：校验行数与字段顺序

```sql
SELECT COUNT(*) FROM kyc_wide;
SELECT user_id, doc_result, data_consistency_result, face_result, event_date
FROM kyc_wide LIMIT 2;
```

- 预期：`COUNT(*)` 返回 **30000**；`LIMIT 2` 返回 2 行，`event_date` 仍是日期、`doc_result` / `face_result` 仍是核验结果值，26 列没有串位。
- 日志证据：该查询被翻译成一个 MapReduce 作业，日志中可见 `Map: 1  Reduce: 1 ... SUCCESS`（[hive_count.log](file:///D:/cxdownload/bigdata-course-labs/%E6%9C%9F%E6%9C%AB%E7%BB%BC%E5%90%88%E5%AE%9E%E9%AA%8C/logs/hive_count.log)），说明 Hive 确实从 `/kyc/data` 读到了数据，外部表映射成立。
- 为什么必须查这两条：`COUNT(*)` 证明数据齐、`LIMIT 2` 证明**字段顺序对**。少查第二条，串位问题会一路带到 Spark 的统计结果里。

## 6. Spark 四组分析

### 6.1 工程与依赖

Maven 工程 `com.lhy.kyc:kyc-spark-demo:1.0-SNAPSHOT`，主类 `com.lhy.kyc.KycAnalysis`，编译目标 JDK 11。

| 依赖 / 插件 | 版本 | 说明 |
|---|---|---|
| `spark-sql_2.12` | 3.5.9 | `scope=provided`，集群上已有 |
| `spark-hive_2.12` | 3.5.9 | `scope=provided`，`enableHiveSupport()` 用 |
| `maven-compiler-plugin` | 3.13.0 | 锁定 `source/target=11`，解决默认编成 target 17 的报错 |

### 6.2 主类核心代码

完整源码见 [KycAnalysis.java](file:///D:/cxdownload/bigdata-course-labs/%E6%9C%9F%E6%9C%AB%E7%BB%BC%E5%90%88%E5%AE%9E%E9%AA%8C/spark/src/main/java/com/lhy/kyc/KycAnalysis.java)，下面是删去 import 与换行后的主干：

```java
public class KycAnalysis {

    // 校验函数：统计 cnt 总和，预期等于 30000
    private static void check(String name, Dataset<Row> df) {
        long total = df.agg(sum("cnt")).first().getLong(0);
        System.out.println(">>> " + name + " 行数=" + df.count() + " cnt合计=" + total);
    }

    public static void main(String[] args) {
        SparkSession spark = SparkSession.builder()
                .appName("KYC Analysis")
                // 提交到虚拟机 spark-submit 运行，下面这行必须注释
                //.master("local[*]")
                .enableHiveSupport()
                .getOrCreate();

        spark.sparkContext().setLogLevel("ERROR");

        String OUT = "file:///home/suzuha/kyc_out";

        // 四条聚合 SQL（与下面表格一一对应）
        Dataset<Row> r1  = spark.sql("SELECT doc_result AS result, COUNT(*) AS cnt FROM kyc_wide GROUP BY doc_result");
        Dataset<Row> r1b = spark.sql("SELECT face_result AS result, COUNT(*) AS cnt FROM kyc_wide GROUP BY face_result");
        Dataset<Row> r2  = spark.sql("SELECT event_date, COUNT(*) AS cnt FROM kyc_wide GROUP BY event_date ORDER BY event_date");
        Dataset<Row> r3  = spark.sql("SELECT doc_type, COUNT(*) AS cnt FROM (" +
                "  SELECT CASE WHEN document_type IS NULL OR TRIM(document_type) = '' " +
                "              THEN '未填写' ELSE document_type END AS doc_type " +
                "  FROM kyc_wide" +
                ") t GROUP BY doc_type ORDER BY cnt DESC");

        r1.show(false); r1b.show(false); r2.show(200); r3.show(false);

        // 校验：四个 cnt 合计都应为 30000
        check("doc_result", r1);
        check("face_result", r1b);
        check("daily", r2);
        check("doc_type", r3);

        r1.coalesce(1).write().format("json").mode("overwrite").save(OUT + "/doc_result");
        r1b.coalesce(1).write().format("json").mode("overwrite").save(OUT + "/face_result");
        r2.coalesce(1).write().format("json").mode("overwrite").save(OUT + "/daily");
        r3.coalesce(1).write().format("json").mode("overwrite").save(OUT + "/doc_type");

        spark.stop();
    }
}
```

四条 SQL 与产出对应：

| 输出目录 | SQL 要点 | 行数 | 大屏用途 |
|---|---|---|---|
| `doc_result` | `doc_result` 分组计数，别名 `result` | 2 | 分组柱状图左簇 |
| `face_result` | `face_result` 分组计数，别名 `result` | 2 | 分组柱状图右簇 |
| `daily` | `event_date` 分组计数，按日期排序 | 160 | 折线图 |
| `doc_type` | 子查询把 NULL / 空串归并为 `未填写`，再分组、按 `cnt` 降序 | 8 | 饼图 |

**代码里三处值得记的设计**：

1. `enableHiveSupport()` 让 Spark 通过 `hive-site.xml` 直连 metastore，**不用走 HiveServer2 重读文件**；
2. `setLogLevel("ERROR")` 压掉刷屏日志，四组 `show()` 才看得清；
3. `check()` 里 `df.agg(sum("cnt")).first().getLong(0)` 是**回算校验**——分组有没有丢记录，看合计是不是 30000 就知道。

> 提醒：源码注释把 `doc_result` 写成"饼图数据源"、`doc_type` 写成"柱状图数据源"，与实际大屏相反。页面 `index.html` 与报告 3.2 节都是 **`doc_type` → 饼图、`doc_result`/`face_result` → 分组柱状图**，以页面为准。

### 6.3 提交与校验输出

```bash
cd ~/kyc_project
spark-submit --class com.lhy.kyc.KycAnalysis kyc-spark-demo-1.0-SNAPSHOT.jar
```

- 为什么不用 `--jars`：`mysql-connector-j-8.0.33.jar` 已预置到 `$SPARK_HOME/jars`，Spark 启动时自动加载，`enableHiveSupport()` 才能连上 MySQL 里的 metastore。
- 关于 `--master`：**代码里 `.master("local[*]")` 是注释掉的**；报告 3.5 节说未传 `--master` 时默认按 `local[*]` 运行，复现说明则提示"若提示 master 未设置，临时加 `--master local[*]`"。两处表述不一致，实际以本机提示为准。
- 预期日志关键行（[spark_submit.log](file:///D:/cxdownload/bigdata-course-labs/%E6%9C%9F%E6%9C%AB%E7%BB%BC%E5%90%88%E5%AE%9E%E9%AA%8C/logs/spark_submit.log)，时间戳 `26/11/28 12:40`）：

  ```
  INFO HiveConf: Found configuration file file:/usr/local/hive-4.0.1/conf/hive-site.xml
  INFO SparkContext: Running Spark version 3.5.9
  INFO SparkContext: OS info Linux, 7.0.0-30-generic, amd64
  INFO SparkContext: Java version 11.0.2
  WARN NativeCodeLoader: Unable to load native-hadoop library ... using builtin-java classes
  INFO SparkContext: Submitted application: KYC Analysis
  INFO JettyUtils: Start Jetty 0.0.0.0:4040 for SparkUI
  ```

  `NativeCodeLoader` 那条是**无害告警**，不影响读写。日志第一行 `Found configuration file ... hive-site.xml` 就是"Spark 真的连上了 Hive"的第一个证据。

- 四组校验输出（顺序与代码一致）：

  ```
  >>> doc_result 行数=2 cnt合计=30000
  >>> face_result 行数=2 cnt合计=30000
  >>> daily 行数=160 cnt合计=30000
  >>> doc_type 行数=8 cnt合计=30000
  ```

### 6.4 检查结果文件

```bash
ls -d ~/kyc_out/*/
for f in ~/kyc_out/*/part-*.json; do echo "== $f"; head -2 "$f"; done
for d in daily doc_type doc_result face_result; do
  printf "%s: " "$d"; wc -l < ~/kyc_out/$d/part-*.json
done
```

- 预期：四个目录 `daily` / `doc_type` / `doc_result` / `face_result`，每个目录**一个** `part-*.json`，行数 **160 / 8 / 2 / 2**。
- 样例：

  ```json
  {"event_date":"2017-05-23","cnt":18}
  {"event_date":"2017-05-24","cnt":32}
  {"event_date":"2017-05-25","cnt":29}
  ```

- 为什么只有一个 part 文件：`coalesce(1)` 把分区收敛成 1；`mode("overwrite")` 保证重跑直接覆盖旧目录。
- ⚠️ 输出是 `file:///home/suzuha/kyc_out`，**虚拟机本地文件系统**，不要用 `hdfs dfs -get` 去取。

## 7. 结果解读

### 7.1 文档审核 vs 人脸核验

| 结果 | doc_result | 占比 | face_result | 占比 |
|---|---|---|---|---|
| clear（通过） | 22566 | 75.22% | 28124 | 93.75% |
| consider（转复核） | 7434 | 24.78% | 1876 | 6.25% |
| 合计 | 30000 | 100% | 30000 | 100% |

人脸核验通过率（93.75%）明显高于文档审核（75.22%），说明**两类校验的判定口径和严格程度不同，不是同一指标的两次测量**。分组柱状图把两组**并列**而不是叠加，正是为了让这个差异一眼可见；如果当初把 4 个数字混进一个主题，就做不出这个判断。

### 7.2 证件类型分布

| 证件类型 | cnt | 占比 |
|---|---|---|
| national_identity_card（身份证） | 9566 | 31.9% |
| driving_licence（驾驶证） | 8448 | 28.2% |
| passport（护照） | 7088 | 23.6% |
| 未填写 | 4405 | 14.7% |
| residence_permit（居留许可） | 487 | 1.6% |
| voter_id（选民证） | 3 | 0.0% |
| work_permit（工作许可） | 2 | 0.0% |
| tax_id（税号） | 1 | 0.0% |

- 前三类合计 9566 + 8448 + 7088 = **25102**，占 **83.7%**，业务高度集中。
- **"未填写" 4405 条（14.7%）不是一种真实证件类型**，而是 `CASE WHEN ... THEN '未填写'` 把 NULL / 空串归并出来的结果。这样处理既让合计仍为 30000，又把数据质量缺口暴露出来，比直接丢掉空值更诚实。
- 选民证 3、工作许可 2、税号 1 属长尾，饼图上显示 0.0% 是正常舍入。

### 7.3 每日趋势与"末期骤降"

- 覆盖 **2017-05-23 ~ 2017-10-31**，但**只有 160 个有记录的日期**：**10-19、10-20 两天无记录，10-21 仅 1 条**，所以日历区间内的折线在末尾会明显掉下来。
- 这是**原始数据集本身缺记录**，不是 Spark 分组遗漏、不是 Kafka 丢消息、也不是前端截断——因为全链路每一层条数都是 160，且 `cnt` 合计仍是 30000。
- 日业务量在数百条量级波动（Y 轴刻度 0 / 143 / 285 / 428 / 571），首几日为 18、32、29、36、29、25。

### 7.4 全链路闭合

| 环节 | 校验 | 结果 |
|---|---|---|
| 本地 → HDFS | `ls -h` 只有 1 个数据文件；`cat \| wc -l` | 30000 行 |
| HDFS → Hive | `SELECT COUNT(*)` | 30000，1 Map 1 Reduce SUCCESS |
| 任务 1 | 160 个日期分组的 `cnt` 求和 | 30000 |
| 任务 2 | 9566+8448+7088+4405+487+3+2+1 | 30000 |
| 任务 3（文档） | 7434 + 22566 | 30000 |
| 任务 3（人脸） | 1876 + 28124 | 30000 |
| Spark → Kafka | 文件行数 vs 主题消息条数 | 160/8/2/2 完全一致 |
| Kafka → 接口 | `/api/data` 四组长度 | `{'daily': 160, 'doc_type': 8, 'doc_result': 2, 'face_result': 2}` |

结论：从抽样样本、HDFS 文件、Hive 查询、Spark 聚合、Kafka 条数一直到前端图表，**没有丢数据、没有失真**，每个大屏数字都能向上追溯。

## 8. 可视化大屏与接口

### 8.1 任务—字段—主题—图形

| 任务 | 依据字段 | 统计逻辑 | 图形 | Kafka 主题 | 条数 |
|---|---|---|---|---|---|
| 1 每日业务量趋势 | `event_date` | 按日期分组计数并排序 | 折线图 | `kyc_daily` | 160 |
| 2 证件类型分布 | `document_type`（空值归并为"未填写"） | 分组计数，按数量降序 | 饼图 | `kyc_doc_type` | 8 |
| 3 审核结果对比 | `doc_result`、`face_result` | 分别分组计数，两组并列 | 分组柱状图 | `kyc_doc_result`、`kyc_face_result` | 2、2 |

**为什么按任务拆主题**：两组结果的 JSON 字段名都叫 `result`，而 Kafka 消息**只有内容、不带来源文件名**。混在一个主题里，消费端无法区分是文档审核还是人脸核验，所以拆成两个主题，柱状图两簇分别标注来源。

> 另有一个历史主题 `kyc_result`，是前期验证"结果流入 Kafka"时留下的过程证据，曾一次消费到 **174** 条（2 条测试消息 + 160 + 8 + 2 + 2）。正式实验不用它，只认 4 个业务主题。

### 8.2 启动 Kafka 并灌入

```bash
# 先 Zookeeper，再 Broker
cd ~/kafka_2.11-2.0.0
nohup bin/zookeeper-server-start.sh config/zookeeper.properties > ~/zk.log 2>&1 &
sleep 5
nohup bin/kafka-server-start.sh config/server.properties > ~/kafka.log 2>&1 &
sleep 10

# 建主题 + 灌入：只执行一次
cd ~/kyc_dashboard
./feed_topics.sh
```

`feed_topics.sh`（31 行）做三件事：建 4 个主题（1 分区、1 副本）→ `--list` 确认 → 按目录把 `part-*.json` 一行一条灌进对应主题，并打印每个目录的行数。灌入用的是：

```bash
cat "$f" | ~/kafka_2.11-2.0.0/bin/kafka-console-producer.sh --broker-list localhost:9092 --topic $topic
```

**Kafka 2.11-2.0.0 的参数差异必须记住**：

| 脚本 | 该用哪个参数 |
|---|---|
| `kafka-topics.sh` | `--zookeeper localhost:2181` |
| `kafka-console-producer.sh` | `--broker-list localhost:9092`（**不接受** `--bootstrap-server`） |
| `kafka-console-consumer.sh` | `--bootstrap-server localhost:9092`（也兼容已弃用的 `--zookeeper`） |

⚠️ **`feed_topics.sh` 只跑一次**：它每次都全量重灌，重跑会让 `kyc_daily` 从 160 变 320，大屏数据直接错。确需重跑，先删四个主题再重建，并重新核对条数。

消费验证（循环 + 超时统计）：

```bash
for t in kyc_daily kyc_doc_type kyc_doc_result kyc_face_result; do
  printf "%s: " "$t"
  ~/kafka_2.11-2.0.0/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic "$t" \
  --from-beginning --timeout-ms 3000 2>/dev/null | grep -c '^{'
done
```

预期输出 `160 / 8 / 2 / 2`，与 `~/kyc_out` 四个目录的行数逐项相同。

### 8.3 server.py：真实订阅而非读文件

`server.py`（102 行）只用 Python 标准库：`http.server` 起 `HTTPServer(("0.0.0.0", 8000))`，`subprocess` 调 Kafka 自带的 `kafka-console-consumer.sh` **逐个主题真实订阅**，`--from-beginning --timeout-ms 3000` 取回后按行解析 JSON。

- 后台线程每 **15 秒**重新订阅一次并刷新缓存；
- 前端每 **5 秒**轮询 `/api/data`；
- `/api/data` 返回 `{"updated": "...", "data": {"daily": [...], "doc_type": [...], "doc_result": [...], "face_result": [...]}}`。

```bash
cd ~/kyc_dashboard
python3 server.py
# 首次取数 {'daily': 160, 'doc_type': 8, 'doc_result': 2, 'face_result': 2}
# 大屏地址: http://localhost:8000
```

- **该终端必须一直开着**，关掉服务就没了。
- 启动后 **20~30 秒**没输出是正常的：顺序订阅 4 个主题，每个都要起一次 JVM 并等超时。

接口校验（本机无 `curl`，用标准库）：

```bash
python3 -c "import urllib.request as u,json; d=json.load(u.urlopen('http://localhost:8000/api/data'))['data']; print({k:len(v) for k,v in d.items()})"
# {'daily': 160, 'doc_type': 8, 'doc_result': 2, 'face_result': 2}
```

### 8.4 index.html：单页三图

| 模块 | 图形 | 实现 | 数据 |
|---|---|---|---|
| ① 每日业务量趋势（`kyc_daily`） | 折线图 | 原生 SVG `polyline` | 2017-05-23 ~ 2017-10-31，共 160 天 |
| ② 证件类型分布（`kyc_doc_type`） | 饼图 | CSS `conic-gradient` | 8 类，合计 30000 |
| ③ 审核结果对比（`kyc_doc_result` / `kyc_face_result`） | 分组柱状图 | 原生 div 高度 | 7434 / 22566、1876 / 28124 |

- 饼图里把 `national_identity_card` 等枚举值映射成中文（身份证/驾驶证/护照…），避免图例看不懂。
- 柱状图把 `clear` 标成"通过"、`consider` 标成"复核"，两簇标题分别写"文档审核结果""人脸核验结果"。
- 顶部显示"数据源：Spark 计算结果 → Kafka 主题订阅"与"最近订阅"时间戳，直接证明数据来自订阅而不是本地文件。

## 9. 排错记录

### 9.1 原文记录过的（报告 4.1 节，共 13 条）

| # | 现象 | 原因 | 解决 |
|---|---|---|---|
| 1 | `hadoop fs -mkdir -p /kyc/data` 报 `Name node is in safe mode` | NameNode 启动初期处于只读安全模式 | 等它自动退出；`hdfs dfsadmin -safemode get` 返回 `Safe mode is OFF` 后重试，`jps` 确认五个 Hadoop 进程齐全 |
| 2 | Hive `COUNT(*)` 只返回 **9216**，不是 30000 | 上传的是上一版**末尾被截断**的 CSV | 重新生成完整样本 `put -f` 覆盖；外部表不用重建、不用 `LOAD DATA`，重查即 30000 |
| 3 | 建表初版只有 25 列，字段有串位风险 | 按脚本推导列序时漏了 `data_consistency_result` | `cat kyc_columns.txt` 核对真实列序，改成 26 列 DDL，再用 `LIMIT 2` 逐列比对 |
| 4 | Spark 报 `com.mysql.cj.jdbc.Driver` 找不到 | `enableHiveSupport()` 要连 MySQL 里的 metastore，但 Spark classpath 缺驱动 | 把 `mysql-connector-j-8.0.33.jar` 从 `$HIVE_HOME/lib` 复制到 `$SPARK_HOME/jars`；不改 `hive-site.xml`、不删 `enableHiveSupport()`、不重新初始化元数据库 |
| 5 | producer 报 `--bootstrap-server` 不是可识别选项 | Kafka 2.0.0 的 console producer 只支持 `--broker-list` | 生产者用 `--broker-list`，消费者用 `--bootstrap-server`，主题管理继续用 `--zookeeper` |
| 6 | `cat` 管道灌入后出现一长串 `>` 提示符，像卡住 | 不是报错，是 console producer 进入逐行输入状态 | 用 consumer 读回并统计行数，确认已写入 |
| 7 | consumer 输出末尾 `TimeoutException` | 没带 `--max-messages`，消费完已有消息会等新消息直到超时 | 用循环 + `--timeout-ms 3000` 统计条数 |
| 8 | 整段脚本粘进终端出现回显错位、两行被串在一起 | 多行内容一次性粘贴到交互式 shell | 改为 `cat > 文件 <<'EOF'` 生成脚本再执行；**EOF 必须带单引号**，否则 `${...}` 会被 shell 展开，网页直接白屏 |
| 9 | 虚拟机没有 `pip3`、没有 `curl` | 系统未预装 | 全程零依赖：`server.py` 只用标准库，订阅调 Kafka 自带脚本；`curl` 换成 `python3 -c "import urllib.request..."`；前端用原生 JS 绘图 |
| 10 | 重跑 `feed_topics.sh` 数据翻倍 | 脚本每次都全量重灌 | 只执行一次；确需重跑先删主题再重建，并重新核对 160/8/2/2 |
| 11 | 两组结果 JSON 字段都叫 `result`，消费端分不清来源 | Kafka 消息只有内容、不带来源文件名 | 按任务拆成 `kyc_doc_result` / `kyc_face_result`，柱状图两簇分别标注 |
| 12 | `server.py` 启动后 20~30 秒无输出，像卡死 | 顺序订阅 4 个主题，每个都要起一次 JVM 并等超时 | 等着即可；若四组全为 0，回 `jps` 查 Zookeeper / Kafka 与主题名 |
| 13 | 大屏截图标题被截断、Y 轴 30000 标签被裁、底部模块被窗口切掉 | 浏览器窗口高度 / 缩放比例不足，属排版问题 | 缩短 title 与模块标题、给数值留 padding；截图时 Ctrl+- 缩小或 F11 全屏，保证三图同框 |

### 9.2 按环境差异推断的（原文未提，供自行排查）

| 现象 | 可能原因 | 处理 |
|---|---|---|
| beeline 报 `Connection refused` | HiveServer2 还没起好 | 多等一会，或看 `/tmp/hiveserver2.log`；`jps` 里应有对应 `RunJar` |
| `spark-submit` 提示 master 未设置 | 代码里 `.master("local[*]")` 被注释，环境也没配 `spark.master` | 临时加 `--master local[*]` 再提交 |
| 用 `hdfs dfs -get` 取结果取不到 | 输出写的是 `file:///home/suzuha/kyc_out`，在本地不在 HDFS | 直接用 `ls` / `cat` 读本地目录 |
| 大屏白屏但接口有数据 | `index.html` 里 JS 报错 | 先访问 `/api/data` 确认后端正常，再看浏览器控制台 |
| 四组数据全为 0 | 主题名不匹配或 `feed_topics.sh` 没跑 | `kafka-topics.sh --list` 核对四个主题名，再重新灌入 |
| 4 GB 内存机器上 Spark 提交后 OOM | 默认 driver / executor 内存偏大 | 显式调小 `--driver-memory`（报告未涉及，属环境差异） |

## 10. 面试/答辩要点

### 10.1 三分钟讲稿骨架（按数据流顺序，个人独立完成全部环节）

> 数据集是天池公开的 KYC 业务数据（编号 93260），两份 CSV 各 176404 行，合并、清洗后等距抽样 3 万行、26 列。
> 第一步 `hadoop fs -put` 上传到 **HDFS 的 `/kyc/data/kyc_sample.csv`**，`ls -h` 看到 6.6 M、`wc -l` 是 30000。
> 第二步在 Hive 建**外部表 `kyc_wide`**，`LOCATION` 指向 `/kyc/data`，`FIELDS TERMINATED BY ','` 按源文件逗号切列，所以不用重复导入；`SELECT COUNT(*)` 复核 30000，日志里是 1 Map 1 Reduce SUCCESS。
> 第三步 Spark 跑四条聚合 SQL，覆盖三个任务：按日期、按证件类型、按文档/人脸两组结果，四组 `sum(cnt)` 全部等于 30000。
> 第四步结果按任务灌进 4 个 Kafka 主题，消费端读到 160 / 8 / 2 / 2，计算和展示就解耦了。
> 第五步 Python 服务订阅这 4 个主题，把折线图、饼图、分组柱状图放在同一个网页。
> 完整度上如实说：**结果端通过 Kafka 自动耦合，数据入口仍是上传**，属于半程方案。

### 10.2 高频追问与应答要点

| 会被问 | 要答出的要点 |
|---|---|
| 数据到底存在哪？ | `/kyc/data/kyc_sample.csv`；`put` 上传、`ls` 可查；外部表 `LOCATION` 就指向这个目录 |
| 为什么用外部表？ | 只记录路径、不搬移数据，删表不删数据；所以覆盖上传新文件后不用重建表、不用 `LOAD DATA` |
| 这个数字怎么来的？ | 顺着"样本 → HDFS 行数 → Hive `COUNT(*)` → Spark 的哪条 SQL → 结果文件 → Kafka 条数 → 接口长度"讲一遍，每层条数对得上 |
| 为什么全用 `string`？ | 两个哈希串 + 大量枚举值，字符串读入不解析失败，统计不用转类型 |
| 分隔符写错会怎样？ | 不报错，但整行被当成一个字段，后面全部串位；所以必须和源 CSV 一致，并用 `LIMIT 2` 验列序 |
| 为什么批处理不用流处理？ | 静态文件是**有界**的，批处理结果确定、可复核；流处理面向无界数据，还要引 DStream、微批间隔与 Kafka 整合依赖 |
| Kafka 在这里干什么？为什么先起 Zookeeper？ | 消息队列做解耦，主题分类、生产者写、消费者订阅；ZK 负责节点注册与协调，Kafka 启动前必须先起 |
| 两组 `result` 有什么区别？ | `kyc_doc_result` 是**证件文档审核**结论，`kyc_face_result` 是**人脸比对核验**结论；字段名相同但语义不同，所以拆两个主题、柱状图两簇分开标注 |
| 为什么折线图末期掉下去？ | 源数据 10-19、10-20 无记录、10-21 仅 1 条，全链条数仍是 160、`cnt` 合计仍 30000，属源数据缺失不是计算错误 |
| "未填写"是什么证件？ | 不是证件类型，是预处理把 NULL / 空串归并出来的数据质量缺口，4405 条占 14.7% |
| 为什么需要 MySQL 驱动？ | Hive 的元数据存在 MySQL，`enableHiveSupport()` 要读 metastore，所以 Spark 运行时 classpath 必须有 JDBC 驱动 |
| 为什么 producer 和 consumer 参数不一样？ | Kafka 2.0.0 的 console producer 只认 `--broker-list`，consumer 用 `--bootstrap-server`，两者不通用 |
| Spark 和 Hive 什么区别？ | Hive 负责**组织数据**（表 + 元数据）并把 SQL 翻成 MapReduce；Spark 负责**计算**，基于内存所以快得多 |
| 为什么三种图必须一个网页？ | 作业硬性条款；三图对应三个任务，同屏才叫"大屏"，也才能一眼看出任务间的对应关系 |
| 代码是 AI 生成的吗，你懂吗？ | 能讲清每段的输入、处理、输出：SQL 分组逻辑、`coalesce(1)` 为什么、`check()` 校验什么、主题为什么拆 |
| 为什么不宣称全链路自动耦合？ | 数据入口是手动上传、Spark 读 Hive 而非 Kafka、也没用 Streaming，只做了结果端耦合，如实说明属哪一档 |

### 10.3 交付物与答辩安排（报告 5.6 节）

- 四项交付物：**项目压缩包**（大屏工程 + Spark 源码与 jar + `kyc_out` 结果 + 复现说明）、**数据集文件**（两份原始 CSV + 样本 + 字段清单）、**实验报告 docx**、**带解说的演示视频**。
- 课程规则：四人小组答辩，各成员讲自己承担的部分；**未参与讲解者按小组成绩 80% 计分**，答辩预留约 30 分钟。本项目为**单人独立完成**，按数据流顺序全程讲解。
- 演示顺序建议：进程与主题列表核验 → Hive 表结构与总行数 → `spark-submit` 运行与校验输出 → Kafka 灌入与消费条数 → 大屏服务启动与三图展示 → 逐任务讲结果含义。

## 附录：全链路自检清单与命令速记

**自检清单**

- [ ] `hadoop fs -ls -h /kyc/data` 只有 1 个数据文件，约 6.6 M
- [ ] `hadoop fs -cat /kyc/data/kyc_sample.csv | wc -l` = 30000
- [ ] `kyc_columns.txt` **没有**被传进 `/kyc/data`
- [ ] `beeline` 能连 `jdbc:hive2://localhost:10000`
- [ ] `SELECT COUNT(*) FROM kyc_wide` = 30000，日志有 `Map: 1 Reduce: 1 ... SUCCESS`
- [ ] `LIMIT 2` 的 `event_date` 是日期、两个 result 是 clear/consider，26 列不串位
- [ ] `spark-submit` 日志第一屏有 `Found configuration file file:/usr/local/hive-4.0.1/conf/hive-site.xml`
- [ ] 四组校验输出为 2/2/160/8，`cnt` 合计均为 30000
- [ ] `~/kyc_out` 四个目录各 1 个 `part-*.json`，行数 160/8/2/2
- [ ] `kafka-topics.sh --list` 含四个 `kyc_*` 业务主题
- [ ] 消费统计输出 160 / 8 / 2 / 2
- [ ] `server.py` 打印"首次取数"与"大屏地址"
- [ ] `/api/data` 四组长度为 160 / 8 / 2 / 2
- [ ] 大屏三图同屏，饼图合计 30000，柱状图四值 7434/22566/1876/28124
- [ ] 大屏顶部「最近订阅」时间戳在刷新（前端 5 s 轮询、后台 15 s 取数）

**速记命令**

```bash
# 1. 上传
start-dfs.sh && start-yarn.sh
hadoop fs -mkdir -p /kyc/data
hadoop fs -put -f ~/kyc_project/data/kyc_sample.csv /kyc/data/
hadoop fs -ls -h /kyc/data && hadoop fs -cat /kyc/data/kyc_sample.csv | wc -l

# 2. Hive
nohup hive --service metastore > /tmp/metastore.log 2>&1 &
nohup hiveserver2 > /tmp/hiveserver2.log 2>&1 &
/usr/local/hive-4.0.1/bin/beeline -u jdbc:hive2://localhost:10000 -n suzuha
#   CREATE EXTERNAL TABLE kyc_wide (...26 string...) ROW FORMAT DELIMITED
#   FIELDS TERMINATED BY ',' STORED AS TEXTFILE LOCATION '/kyc/data';
#   SELECT COUNT(*) FROM kyc_wide;   -- 30000

# 3. Spark
cd ~/kyc_project && spark-submit --class com.lhy.kyc.KycAnalysis kyc-spark-demo-1.0-SNAPSHOT.jar
ls -d ~/kyc_out/*/ && for f in ~/kyc_out/*/part-*.json; do head -2 "$f"; done

# 4. Kafka
cd ~/kafka_2.11-2.0.0
nohup bin/zookeeper-server-start.sh config/zookeeper.properties > ~/zk.log 2>&1 &
nohup bin/kafka-server-start.sh config/server.properties > ~/kafka.log 2>&1 &
cd ~/kyc_dashboard && ./feed_topics.sh      # 只跑一次

# 5. 大屏
cd ~/kyc_dashboard && python3 server.py     # 终端保持打开
python3 -c "import urllib.request as u,json; d=json.load(u.urlopen('http://localhost:8000/api/data'))['data']; print({k:len(v) for k,v in d.items()})"
```

**与前面实验的联系**：实验1 的 HDFS 上传与 Shell 命令、实验6/7 的 Hive 建表与 JDBC、实验9 的 Spark SQL 分组聚合与 `coalesce(1).write`、实验10 的 `spark-submit` 提交，都是这个期末的零件；Kafka 与前端可视化是本项目新增的两段。真正新增的能力不是某个组件，而是**用行数回算把四层串成一条能自证的链路**。
