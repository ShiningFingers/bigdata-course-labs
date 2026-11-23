# 实验10：Spark Standalone 集群与 WordCount 程序提交 —— 学习笔记

## 1. 一句话说明这个实验在做什么

在单机伪分布式环境上，把**已启动的 Spark Standalone 集群**（Master 7077 / 监控 8080，1 个 Worker）和 **HDFS**（9000 / 9870）一起用起来：`jps` 核验进程 → `spark-shell` 以 `spark://localhost:7077` 连集群跑 RDD 词频 → 数据上传 HDFS → 复制 Spark 自带样例包为 `wc.jar` → `spark-submit` 提交到集群 → 在 8080 看到 `JavaWordCount` 记录为 `FINISHED`。产出物是 `wc.jar`、`output_standalone` 结果目录和一份完整提交日志 `wc-submit.log`。

## 2. 环境与前置条件

| 项 | 值 | 说明 |
|---|---|---|
| 系统 | Ubuntu 单机伪分布式 | 一台机器同时跑 HDFS 与 Spark 守护进程 |
| 内存 | 4 GB | 报告"硬件与操作系统"表 |
| 用户 / 主机 | suzuha@lhy | 路径以 `/home/suzuha/` 开头 |
| 网络地址 | 192.168.88.129 | 同时可用 `localhost`、`127.0.0.1` 访问本机服务 |
| JDK | 11.0.2 | 决定 Spark 上限：4.x 需 JDK 17+，故选 3.5.9 |
| Hadoop | 3.4.2 | 提供 HDFS；选 `bin-hadoop3` 发行包匹配 |
| Spark | 3.5.9 | 提供 Master、Worker、spark-shell、spark-submit、examples jar |
| Scala | 2.12.18 | shell 内置；examples jar 亦为 `_2.12` 构建 |
| Hive / HBase / MySQL | 4.0.1 / 2.5.16 / 8.0.46 | 环境中已装，本实验**不调用** |
| 实验日期 | 20261121 | 报告封面表格 |

**关键路径与端口**：

| 类别 | 名称 | 取值 |
|---|---|---|
| 安装路径 | SPARK_HOME | /usr/local/spark-3.5.9-bin-hadoop3 |
| 数据 | 本地测试数据 | /home/suzuha/sparkdata/word.txt |
| 数据 | HDFS 测试目录 | /20242093/word.txt |
| 产物 | 应用程序包 | /home/suzuha/sparkdata/wc.jar |
| 产物 | spark-shell 落盘目录 | /home/suzuha/sparkdata/output_standalone |
| 产物 | 提交日志 | /home/suzuha/sparkdata/wc-submit.log |
| 服务 | HDFS 默认文件系统 | hdfs://localhost:9000 |
| 服务 | 集群提交 master | spark://127.0.0.1:7077 |
| Web UI | 集群状态 | http://localhost:8080 |
| Web UI | 应用作业详情 | http://localhost:4040 |
| Web UI | HDFS NameNode | 9870 端口（非旧资料的 50070） |
| 主类 | WordCount 入口 | org.apache.spark.examples.JavaWordCount |

**前置条件**：
- Spark 与 HDFS 已安装（见实验8、实验1）
- **Master 与 Worker 进程在实验开始前已启动**：`jps` 里已有 `5953 Master`、`6154 Worker`
- ⚠️ 报告**未记录** Master / Worker 的启动命令（原文未说明）。只写了"启动 Master、Worker，用 jps 列出 Java 进程"这一目的。Spark 官方脚本为 `sbin/start-master.sh` 与 `sbin/start-worker.sh`（旧版为 `start-slave.sh`），属课程环境的外部操作，实际以本机为准。

## 3. 关键概念速览

- **Standalone 集群**：Spark 自带的资源管理器，主从结构。**Master** 管资源与调度（7077 提交端口、8080 监控页面），**Worker** 提供 CPU 与内存（本实验 2 Cores、2.8 GiB）。
- **Driver 与 Executor**：Driver 跑你的 `main`（或 spark-shell 的解释器），把任务分给 Worker 上的 Executor 执行。日志里的 `executor 0 (192.168.88.129)` 就是它。
- **Master URL**：`local[2]` 是单机多线程，`spark://主机:7077` 才是提交到独立集群。本实验两种都用过，正好对比。
- **spark-submit 四段式**：`--class`（入口主类）+ `--master`（集群地址）+ `application-jar`（程序包）+ `application-arguments`（传给 main 的参数，这里是 HDFS 输入路径）。
- **application-jar 与 --class 的关系**：jar 里必须真有这个主类，否则提交即失败。本实验把 Spark 自带的 `spark-examples_2.12-3.5.9.jar` 复制改名为 `wc.jar`，再用 `jar tf | grep` 确认 `JavaWordCount.class` 在包内。
- **HDFS URI**：提交给集群后数据要能被各 Executor 按统一地址读取，所以输入写完整 `hdfs://localhost:9000/20242093/word.txt`，避免被当成本地路径。
- **jps**：Java Process Status，列出本机 Java 进程。`Master`、`Worker`、`NameNode`、`DataNode`、`SecondaryNameNode` 是否齐全，一眼可判。
- **8080 vs 4040**：8080 是 **Master 的集群级页面**，看 Workers 与 Completed Applications，应用结束记录仍在；4040 是**单个应用的作业页**，随应用结束而关闭。
- **shuffle 与顺序**：`reduceByKey` 按 key 哈希分区，`collect` 的输出顺序不固定。两次运行顺序不同**不是错误**，正确性要看"词—计数"对应关系。

## 4. 完整操作步骤

### Step 1：摸底——进程、样例 jar、可用的主类

```bash
jps
ls $SPARK_HOME/examples/jars/
jar tf $SPARK_HOME/examples/jars/spark-examples_2.12-3.5.9.jar | grep -i wordcount
```

- 干什么：提交前确认三件事——集群进程在不在、样例 jar 在不在、jar 里有没有可用的批处理主类。
- 预期结果：

| 检查项 | 实测结果 | 结论 |
|---|---|---|
| `jps` | 5953 Master、6154 Worker、8457 Jps | Spark 集群在，**HDFS 未在** |
| `examples/jars` | `scopt_2.12-3.7.1.jar`、`spark-examples_2.12-3.5.9.jar` | 样例 jar 可用 |
| 主类检索 | 存在 `org/apache/spark/examples/JavaWordCount.class` | 选定为提交入口 |

- 为什么选 `JavaWordCount` 而不是别的：`jar tf` 出来的 WordCount 类很多，绝大多数在 `streaming` 或 `sql/streaming` 包里，需要 socket 或 Kafka 持续喂数据；只有 `org/apache/spark/examples/JavaWordCount` 是面向**静态文件的批处理**程序，与本实验输入形态一致。

### Step 2：启动 HDFS 并再次核验

```bash
start-dfs.sh && jps
```

- 干什么：HDFS 没起，Executor 读 `hdfs://` 会失败，所以先补上。`&&` 表示启动成功后再执行 `jps`。
- 预期 `jps` 结果：

| 进程 | PID | 归属 |
|---|---|---|
| Master | 5953 | Spark Standalone |
| Worker | 6154 | Spark Standalone |
| NameNode | 8780 | HDFS |
| DataNode | 8927 | HDFS |
| SecondaryNameNode | 9194 | HDFS |
| Jps | 9319 | 查询命令自身 |

- 启动输出中有 `Starting datanodes`、`Starting secondary namenodes [lhy]`。
- ⚠️ 启动日志里的 `NativeCodeLoader` 提示是"未能加载 Hadoop 本地库"的**无害告警**，不影响读写。
- 本次**没有**重新执行 `namenode -format`，避免破坏已有 HDFS 元数据。

### Step 3：spark-shell 连集群跑 RDD 词频

```bash
spark-shell --master spark://localhost:7077
```

在 `scala>` 下依次输入：

```scala
val lines = sc.textFile("file:///home/suzuha/sparkdata/word.txt")
val wordCount = lines.flatMap(line => line.split(" ")).map(word => (word, 1)).reduceByKey((a, b) => a + b)
wordCount.collect()
wordCount.sortBy(_._2, false).collect()
wordCount.saveAsTextFile("file:///home/suzuha/sparkdata/output_standalone")
:quit
```

- 预期输出（关键行）：
  ```
  lines: org.apache.spark.rdd.RDD[String] = file:///home/suzuha/sparkdata/word.txt MapPartitionsRDD[1] at textFile at <console>:23
  wordCount: org.apache.spark.rdd.RDD[(String, Int)] = ShuffledRDD[4] at reduceByKey at <console>:23
  res0: Array[(String, Int)] = Array((scala,2), (刘浩宇,3), (20242093,3), (hello,3), (world,1), (spark,3), (大数据系统基础,1), (hadoop,1))
  res1: Array[(String, Int)] = Array((刘浩宇,3), (20242093,3), (hello,3), (spark,3), (scala,2), (world,1), (大数据系统基础,1), (hadoop,1))
  ```
- 连集群和连本地有什么可观察的差别：连集群时应用会出现在 8080 的 **Running Applications** 里，并在 4040 留下 Job 记录，作业由 Worker 上的 Executor 执行。
- `ShuffledRDD[4]` 说明 `reduceByKey` 触发了 shuffle；`collect` 顺序不固定，两次运行不一样属正常。
- 退出后在终端核对落盘：
  ```bash
  ls -l ~/sparkdata/output_standalone && cat ~/sparkdata/output_standalone/part-*
  ```
  预期：
  ```
  -rw-r--r-- 1 suzuha suzuha 47 11月 21 10:07 part-00000
  -rw-r--r-- 1 suzuha suzuha 57 11月 21 10:07 part-00001
  -rw-r--r-- 1 suzuha suzuha  0 11月 21 10:07 _SUCCESS
  ```
  ```
  (刘浩宇,3)
  (20242093,3)
  (hello,3)
  (spark,3)
  (scala,2)
  (world,1)
  (大数据系统基础,1)
  (hadoop,1)
  ```
- 为什么是两个 part 文件：分区数为 2，每个分区写一个文件。

### Step 4：准备含学号姓名的数据并上传 HDFS

```bash
hdfs dfs -mkdir -p /20242093 && hdfs dfs -put /home/suzuha/sparkdata/word.txt /20242093/ && hdfs dfs -cat /20242093/word.txt
```

- 干什么：建以学号命名的目录，上传本地 `word.txt`，再回读校验。
- 预期 `cat` 输出 8 行：

| 行号 | 内容 | 含学号姓名 |
|---|---|---|
| 1 | 20242093 刘浩宇 | 是 |
| 2 | hello spark | 否 |
| 3 | hello scala | 否 |
| 4 | hello world | 否 |
| 5 | spark scala | 否 |
| 6 | 20242093 刘浩宇 | 是 |
| 7 | spark hadoop | 否 |
| 8 | 20242093 刘浩宇 大数据系统基础 | 是 |

- 为什么放 HDFS 而不是继续用本地路径：提交到集群后任务由 Worker 上的 Executor 执行，HDFS 路径能保证各 Executor 按统一地址读到同一份数据；以学号命名目录也便于在 HDFS 里定位本人数据。

### Step 5：把 WordCount 程序导出为 wc.jar

```bash
cp $SPARK_HOME/examples/jars/spark-examples_2.12-3.5.9.jar ~/sparkdata/wc.jar && jar tf ~/sparkdata/wc.jar | grep JavaWordCount && hdfs getconf -confKey fs.defaultFS
```

- 干什么：复制样例 jar 并改名成题目要求的 `wc.jar`，用 `jar tf` 验证主类仍在包内，再取出 HDFS 默认文件系统地址用于拼完整 URI。
- 预期输出：
  ```
  org/apache/spark/examples/JavaWordCount.class
  hdfs://localhost:9000
  ```
- 为什么要这一步：`spark-submit --class` 指定的类必须在 jar 里真实存在；`hdfs getconf -confKey fs.defaultFS` 拿到的 `hdfs://localhost:9000` 就是后面输入路径的前缀。

### Step 6：spark-submit 提交到集群

```bash
spark-submit --class org.apache.spark.examples.JavaWordCount --master spark://127.0.0.1:7077 ~/sparkdata/wc.jar hdfs://localhost:9000/20242093/word.txt 2>&1 | tee ~/sparkdata/wc-submit.log
```

- 干什么：按四段式提交应用；`2>&1` 把标准错误并入标准输出，`tee` 同时打印到屏幕并写入日志留档。
- 预期输出（词频部分）：
  ```
  scala: 2
  spark: 3
  大数据系统基础: 1
  刘浩宇: 3
  hadoop: 1
  20242093: 3
  hello: 3
  world: 1
  ```
- 预期日志关键行：
  ```
  26/11/21 10:52:07 INFO TaskSetManager: Starting task 0.0 in stage 1.0 (TID 1) (192.168.88.129, executor 0, partition 0, NODE_LOCAL, 8988 bytes)
  26/11/21 10:52:07 INFO TaskSetManager: Finished task 0.0 in stage 1.0 (TID 1) in 365 ms on 192.168.88.129 (executor 0) (1/1)
  26/11/21 10:52:07 INFO DAGScheduler: ResultStage 1 (collect at JavaWordCount.java:53) finished in 0.392 s
  26/11/21 10:52:07 INFO DAGScheduler: Job 0 finished: collect at JavaWordCount.java:53, took 3.401257 s
  26/11/21 10:52:07 INFO SparkContext: SparkContext is stopping with exitCode 0.
  26/11/21 10:52:08 INFO SparkContext: Successfully stopped SparkContext
  ```
- 日志怎么读：`NODE_LOCAL` 表示数据本地性；`executor 0 (192.168.88.129)` 说明任务确实在 Worker 上跑；`took 3.401257 s` 是作业耗时；`exitCode 0` 是正常退出。最后还会打印 `ShutdownHookManager: Deleting directory /tmp/spark-...` 清理临时目录。
- 为什么把日志全量留下：只传结果截图无法证明结果是怎么跑出来的；完整命令 + 全量日志 + Web UI 记录三者才能互相印证。

### Step 7：在 8080 核验集群与应用状态

浏览器访问 `http://localhost:8080`，刷新后查看：

| 页面区域 | 内容 |
|---|---|
| Status | ALIVE；Drivers 为 0 Running、0 Completed |
| Workers | 1 个；ID `worker-20261121093951-192.168.88.129-43453`，地址 `192.168.88.129:43453`，State ALIVE，2 Cores、2.8 GiB 内存均未占用 |
| Completed Applications | `app-20261121105158-0001` JavaWordCount，2 Cores、每 Executor 1024.0 MiB，2026/11/21 10:51:58 由 suzuha 提交，FINISHED，10 s |
| Completed Applications | `app-20261121095015-0000` Spark shell，2 Cores、每 Executor 1024.0 MiB，2026/11/21 09:50:15 由 suzuha 提交，FINISHED，20 min |

- 本条 `JavaWordCount FINISHED 10 s` 是"应用确实提交到集群并正常结束"的最终证据；`Spark shell` 那条是 Step 3 的交互会话。
- **8080 与 4040 分工**：8080 是集群级页面，应用结束后记录仍在；4040 是应用级页面，应用一停就下线。所以 Step 3 时 4040 能看 Job 列表，提交结束后只能回 8080 看 Completed Applications。

## 5. 代码讲解

**实验主体不是自己写的程序，而是"用现成程序 + 正确提交参数"**。核心代码有两段：一段在 spark-shell 里验证算子链，一段是提交命令本身。

### 5.1 spark-shell 里的算子链

```scala
val lines = sc.textFile("file:///home/suzuha/sparkdata/word.txt")
val wordCount = lines
  .flatMap(line => line.split(" "))
  .map(word => (word, 1))
  .reduceByKey((a, b) => a + b)
wordCount.collect()
wordCount.sortBy(_._2, false).collect()
wordCount.saveAsTextFile("file:///home/suzuha/sparkdata/output_standalone")
```

| 语句 | 算子类型 | 作用 |
|---|---|---|
| `sc.textFile` | 创建 RDD | 按行读取文本文件 |
| `flatMap` | 转换 | 按空格切分每行，摊平为单词 |
| `map` | 转换 | 每个单词映射为 `(单词, 1)` |
| `reduceByKey` | 转换（含 shuffle） | 按 key 累加计数 |
| `collect` | 行动 | 触发计算并把结果收回 Driver |
| `sortBy(_._2, false)` | 转换 | 按计数降序 |
| `saveAsTextFile` | 行动 | 落盘为 part 文件与 `_SUCCESS` |

- 转换算子只构建血缘，不提交作业；`collect()`、`saveAsTextFile()` 才真正提交 Job。所以敲完前三行不会有任何计算发生。

### 5.2 JavaWordCount 是什么

`org.apache.spark.examples.JavaWordCount` 是 Spark 自带样例中的**批处理** WordCount（源码在 examples 模块，日志里 `collect at JavaWordCount.java:53` 就是它调用 `collect` 的那一行）。它的逻辑与上面 Scala 链完全等价，只是用 Java 写、以 jar 形式提交。本实验**没有自己编写编译**，而是复制样例 jar 改名，这一点报告在"不足"里也明确写了。

### 5.3 提交命令逐段拆解

| 组成段 | 取值 | 说明 |
|---|---|---|
| `--class` | `org.apache.spark.examples.JavaWordCount` | 批处理 WordCount 入口 |
| `--master` | `spark://127.0.0.1:7077` | 向独立集群管理器提交，7077 为默认端口 |
| application-jar | `~/sparkdata/wc.jar` | 上一步导出的程序包 |
| application-arguments | `hdfs://localhost:9000/20242093/word.txt` | 完整 HDFS URI 作为输入文件 |
| 输出留档 | `2>&1 \| tee ~/sparkdata/wc-submit.log` | 保留全量日志而非只留结果行 |

- 注意 `--master` 这里的 `127.0.0.1` 与 spark-shell 的 `localhost` 指向同一台机器，两种写法在本机等价。
- 报告未显式指定 `--deploy-mode`、`--executor-memory`、`--executor-cores`，全部走默认值（页面显示 2 Cores、每 Executor 1024.0 MiB）。

### 5.4 数据自洽与两种模式对比

源文件 8 行：前 7 行各 2 个词，第 8 行 3 个词 → 7×2+3 = **17 个单词**；词频求和 3+3+3+3+2+1+1+1 = **17**，闭合。

| 单词 | Local 模式 spark-shell（实验8） | Standalone 集群 spark-submit | 是否一致 |
|---|---|---|---|
| 20242093 | 3 | 3 | 一致 |
| 刘浩宇 | 3 | 3 | 一致 |
| hello | 3 | 3 | 一致 |
| spark | 3 | 3 | 一致 |
| scala | 2 | 2 | 一致 |
| world | 1 | 1 | 一致 |
| hadoop | 1 | 1 | 一致 |
| 大数据系统基础 | 1 | 1 | 一致 |

- 两次运行用同一份数据、同一套算子，结果逐项相同，说明**提交方式改变不影响计算语义**；这是本实验的交叉验证设计。

## 6. 截图对照说明

报告"运行过程可追溯性说明"一节把截图编号为图1–图8，对应关系如下：

| 报告截图 | 内容转写 |
|---|---|
| 图1（jps，image2） | `Starting datanodes` / `Starting secondary namenodes [lhy]` 后 `jps` 输出 `5953 Master`、`9319 Jps`、`9194 SecondaryNameNode`、`6154 Worker`、`8780 NameNode`、`8927 DataNode`。同一张图下半部分还有 `hdfs dfs -mkdir -p /20242093 && hdfs dfs -put ... && hdfs dfs -cat /20242093/word.txt` 的 8 行回读结果（该图在文档中出现两次，Step 4 处再次引用）。 |
| 图2（spark-shell 算子链，image3） | `val lines = sc.textFile("file:///home/suzuha/sparkdata/word.txt")` → `lines: ... MapPartitionsRDD[1] at textFile at <console>:23`；`val wordCount = lines.flatMap(...).map(...).reduceByKey(...)` → `ShuffledRDD[4] at reduceByKey`；`wordCount.collect()` → `res0: Array[(String, Int)] = Array((scala,2), (刘浩宇,3), (20242093,3), (hello,3), (world,1), (spark,3), (大数据系统基础,1), (hadoop,1))`；`sortBy(_._2, false).collect()` → `res1` 降序。 |
| 图3（4040 Job 列表，image4） | 页面 `http://localhost:4040/jobs/`，标题 `Spark Jobs`，User: suzuha，Total Uptime 15 min，Scheduling Mode FIFO，Completed Jobs: 3。Job 2 `collect at <console>:24` 0.2 s、Job 1 `sortBy at <console>:24` 0.1 s、Job 0 `collect at <console>:24` 2 s。 |
| 图4（8080 运行中，image5） | `http://localhost:8080`：Memory in use 2.8 GiB Total, 1024.0 MiB Used；Applications: 1 Running, 0 Completed；Status ALIVE；Workers(1) `worker-20261121093951-192.168.88.129-43453` ALIVE、2 (2 Used) Cores、2.8 GiB (1024.0 MiB Used)；Running Applications(1) `app-20261121095015-0000` Spark shell，RUNNING，15 min。 |
| spark-shell 落盘核对（image6） | `wordCount.sortBy(_._2, false).saveAsTextFile("file:///home/suzuha/sparkdata/output_standalone")`；`:quit`；`ls -l ~/sparkdata/output_standalone && cat ~/sparkdata/output_standalone/part-*` 输出 `part-00000`(47 B)、`part-00001`(57 B)、`_SUCCESS`(0 B) 及 8 行 `(单词,次数)`。 |
| 8080 spark-shell 结束（image7） | Applications: 0 Running, 1 Completed；Completed Applications(1) `app-20261121095015-0000` Spark shell，FINISHED，20 min。 |
| 图5（HDFS 回读，image2 复用） | `hdfs dfs -cat /20242093/word.txt` 输出 8 行，第 1、6、8 行含 `20242093 刘浩宇`。 |
| 图6（jar 与默认文件系统，image8） | `cp $SPARK_HOME/examples/jars/spark-examples_2.12-3.5.9.jar ~/sparkdata/wc.jar && jar tf ~/sparkdata/wc.jar \| grep JavaWordCount && hdfs getconf -confKey fs.defaultFS` 输出 `org/apache/spark/examples/JavaWordCount.class`、`hdfs://localhost:9000`。 |
| 图7（提交日志，image9 / image10） | 时间戳 26/11/21 10:52:07 的日志：`ResultStage 1 (collect at JavaWordCount.java:53) finished in 0.392 s`、`Job 0 finished: collect at JavaWordCount.java:53, took 3.401257 s`，随后是 `scala: 2 / spark: 3 / 大数据系统基础: 1 / 刘浩宇: 3 / hadoop: 1 / 20242093: 3 / hello: 3 / world: 1`；收尾 `SparkContext is stopping with exitCode 0`、`Stopped Spark web UI at http://192.168.88.129:4040`、`Successfully stopped SparkContext`、`ShutdownHookManager: Deleting directory /tmp/spark-...`。 |
| 图8（8080 提交后，image11） | Completed Applications(2)：`app-20261121105158-0001` JavaWordCount，FINISHED，10 s；`app-20261121095015-0000` Spark shell，FINISHED，20 min。Workers(1) ALIVE，2 (0 Used) Cores，2.8 GiB (0.0 B Used)。 |

> 注：文档第1张图（image1）为校徽装饰图，不含操作信息，略；图5 处复用了图1 的截图。

## 7. 常见报错与排查

### 原文提到过的（报告"调试过程记录"表，共 8 条）

| 现象 | 原因 | 解决方法 |
|---|---|---|
| 首次 `jps` 无 NameNode、DataNode | 只启动了 Spark 集群，HDFS 未启动 | `start-dfs.sh` 后再核验，三个 HDFS 进程齐全 |
| 启动日志出现 `NativeCodeLoader` 告警 | 未能加载 Hadoop 本地库 | 属无害告警，不处理，HDFS 读写正常 |
| 检索到大量 WordCount 类 | 多数为 streaming 样例，需外部数据源 | 只选批处理主类 `org.apache.spark.examples.JavaWordCount` |
| 需确定 HDFS 完整地址 | 提交参数写完整 URI，避免被当成本地路径 | `hdfs getconf -confKey fs.defaultFS` 得到 `hdfs://localhost:9000` |
| `spark-submit` 输出信息量过大 | Spark 默认打印大量 INFO 日志 | `2>&1` 合并并 `tee` 全量留档，不删日志 |
| 两次运行的输出顺序不同 | `reduceByKey` 按 key 哈希分区，`collect` 顺序不固定 | 以"词—计数"对应关系核对，不以顺序判定正确性 |
| 提交后 4040 页面关闭 | 应用结束时 SparkContext 停止，应用级 UI 随之下线 | 改看 8080 的 Completed Applications 记录 |
| 需确认提交目标确为集群 | 仅看终端结果无法区分本地与集群 | 由日志中 `executor 0 (192.168.88.129)` 与 8080 的 FINISHED 记录共同确认 |

### 按环境差异推断的（报告未提，供自行排查）

| 现象 | 可能原因 | 处理 |
|---|---|---|
| `spark-shell --master spark://...` 报连接被拒 | Master 没起或 7077 端口不对 | 先 `jps` 看有没有 `Master`；8080 页面 Status 应为 ALIVE |
| `spark-submit` 报 `ClassNotFoundException` | `--class` 写错，或 jar 里没有该类 | `jar tf wc.jar \| grep JavaWordCount` 先确认 |
| 提交后报 `NoSuchMethodError` / 版本不匹配 | jar 是 `_2.12` 以外版本，或 Spark 版本不一致 | 用与本机 Spark 同版本的 examples jar |
| 读 HDFS 报 `FileNotFound` 或当成相对路径 | 输入只写了 `/20242093/word.txt` | 写完整 `hdfs://localhost:9000/...` |
| `hdfs dfs -put` 报 `Permission denied` | 当前用户对目标目录无写权限 | 用本人用户建目录，或改 HDFS 目录属主 |
| HDFS 刚启动读写报安全模式 | NameNode 处于 safemode | `hdfs dfsadmin -safemode get` 查看，必要时 `leave` |
| 提交后 executor 启动失败 | 4 GB 机器上默认内存偏大 | 报告未涉及；可显式 `--executor-memory` 调小 |
| 提交看似成功但 8080 无记录 | `--master` 误写成 `local[*]`，作业根本没进集群 | 检查提交命令的 `--master` 是否为 `spark://127.0.0.1:7077` |

## 8. 自检清单

- [ ] `jps` 同时能看到 `Master`、`Worker`（Spark）与 `NameNode`、`DataNode`、`SecondaryNameNode`（HDFS）
- [ ] `ls $SPARK_HOME/examples/jars/` 能看到 `spark-examples_2.12-3.5.9.jar`
- [ ] `jar tf ... | grep -i wordcount` 能找到 `org/apache/spark/examples/JavaWordCount.class`
- [ ] `spark-shell --master spark://localhost:7077` 能进入 `scala>`，且 8080 的 Running Applications 里出现 Spark shell
- [ ] `wordCount.collect()` 返回 8 个单词，顺序不固定但计数正确
- [ ] `output_standalone/` 下有 `part-00000`、`part-00001`、`_SUCCESS`
- [ ] `hdfs dfs -cat /20242093/word.txt` 输出 8 行，第 1、6、8 行含 `20242093 刘浩宇`
- [ ] `~/sparkdata/wc.jar` 存在，`jar tf` 能查到 `JavaWordCount.class`
- [ ] `hdfs getconf -confKey fs.defaultFS` 输出 `hdfs://localhost:9000`
- [ ] `spark-submit` 输出 8 行词频，`20242093` 与 `刘浩宇` 均为 3
- [ ] 日志中有 `executor 0 (192.168.88.129)`、`took 3.4... s`、`exitCode 0`
- [ ] `wc-submit.log` 已生成，内容为全量日志
- [ ] 8080 的 Completed Applications 中新增 `JavaWordCount`，State 为 `FINISHED`
- [ ] 词频求和 17 与源文件分词总数 17 闭合

## 9. 小结 + 易忘命令速记

**小结**：本实验的核心不是写代码，而是**把程序和集群接起来并留下证据**。链路是：`jps` 确认 Spark 与 HDFS 两套进程都在 → `spark-shell` 连 7077 验证算子链正确 → 数据上传 HDFS 让各 Executor 都能读 → 复制样例 jar 成 `wc.jar` 并用 `jar tf` 确认主类 → `spark-submit` 四段式提交 → 8080 看 `FINISHED`。三个易错点：HDFS 没启动就提交、输入路径不写完整 `hdfs://`、`--master` 误写成 `local` 导致"看起来跑通了但没进集群"。另一个重要认识是 **8080 看集群、4040 看应用**，后者随应用结束消失，所以留档要靠 8080 和日志。

**易忘命令速记**：

```bash
# 1. 摸底
jps
ls $SPARK_HOME/examples/jars/
jar tf $SPARK_HOME/examples/jars/spark-examples_2.12-3.5.9.jar | grep -i wordcount

# 2. 启动 HDFS 并核验
start-dfs.sh && jps

# 3. 连集群跑词频
spark-shell --master spark://localhost:7077
#   sc.textFile / flatMap / map / reduceByKey / collect / sortBy / saveAsTextFile
#   :quit
ls -l ~/sparkdata/output_standalone && cat ~/sparkdata/output_standalone/part-*

# 4. 数据入 HDFS
hdfs dfs -mkdir -p /20242093 && hdfs dfs -put /home/suzuha/sparkdata/word.txt /20242093/ && hdfs dfs -cat /20242093/word.txt

# 5. 导出 wc.jar 并确认主类 / 默认文件系统
cp $SPARK_HOME/examples/jars/spark-examples_2.12-3.5.9.jar ~/sparkdata/wc.jar && jar tf ~/sparkdata/wc.jar | grep JavaWordCount && hdfs getconf -confKey fs.defaultFS

# 6. 提交
spark-submit --class org.apache.spark.examples.JavaWordCount --master spark://127.0.0.1:7077 ~/sparkdata/wc.jar hdfs://localhost:9000/20242093/word.txt 2>&1 | tee ~/sparkdata/wc-submit.log
```

**与实验8 的联系**：实验8 是 `local[2]`（单机多线程），本实验是 `spark://...:7077`（独立集群的 Driver/Executor）。同一份 `word.txt`、同一套算子，两种模式结果逐项一致，正好说明"提交方式不影响计算语义，只影响资源从哪来"。Spark SQL 部分见实验9。
