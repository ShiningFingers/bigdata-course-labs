# 实验9：Spark SQL 装入、处理、保存数据 —— 学习笔记

## 1. 一句话说明这个实验在做什么

在 **Local 模式**的 `spark-shell` 里，用 `spark.read` 把一份 7 行选课 CSV 装入为**带 Schema 的 DataFrame**，注册临时视图后用**一条标准 SQL** 完成"按人分组、计数、求平均、按平均分降序"，最后用 `coalesce(1).write` 覆盖写成**带表头的本地 CSV**，产出 `part-*.csv` 与 `_SUCCESS`。

## 2. 环境与前置条件

| 项 | 值 | 说明 |
|---|---|---|
| Spark 版本 | 3.5.9 | 与实验8 同一套安装（`bin-hadoop3`） |
| Hadoop 版本 | 3.4.2 | 本实验只用本地文件系统，未走 HDFS |
| JDK 版本 | 11.0.2 | 启动信息中显示 |
| Scala 版本 | 2.12.18 | spark-shell 内置 |
| 运行模式 | Local `local[2]` | 启动信息 `master = local[2]` |
| 操作系统用户 / 主机 | suzuha / lhy | 路径全部以 `/home/suzuha/` 开头 |
| 内存 | 4 GB | 单机伪分布式 |
| SPARK_HOME | /usr/local/spark-3.5.9-bin-hadoop3 | 报告中"关键路径"表 |
| Web UI | http://192.168.88.129:4040 | 启动信息中打印 |
| 测试数据 | /home/suzuha/sparkdata/student.csv | 1 行列头 + 7 行数据 |
| 结果目录 | /home/suzuha/sparkdata/result | 保存目标 |
| 实验日期 | 20261120 | 报告封面表格 |

**前置准备**：
- 实验8 已装好 Spark 3.5.9，`spark-shell --master local[2]` 能正常进入 `scala>`
- 环境中另有 Hive 4.0.1、HBase 2.5.16、MySQL 8.0.46（报告"软硬件环境"表列出，本实验**不调用**）

## 3. 关键概念速览

- **Spark SQL**：Spark 中处理**结构化数据**的模块。用 SQL 或 DataFrame API 处理 CSV、JSON、数据库表、Hive 表，不用手写字段拆分。报告概括其四大特点：易整合、统一数据访问方式、集成 Hive、标准连接方式。
- **SparkSession**：Spark 2.0+ 的应用主入口，内部包含 SparkContext、SQLContext、HiveContext。`spark-shell` 启动时自动创建，变量名就是 `spark`。
- **SparkContext（sc）**：Spark 的老入口，面向 RDD 与文本文件。装结构化数据用它不行，得用 `spark`。这是本实验第一个"为什么"。
- **DataFrame**：在 RDD 基础上加了 **Schema**（列名 + 字段类型）的分布式二维表。正因为有 Schema，才能直接套 SQL；也正因为类型是"推断"出来的，聚合前必须用 `printSchema` 核对。
- **header / inferSchema**：读 CSV 的两个关键选项，**默认都是 false**。不开 header，首行 `id,name,course,score` 会被当成一条数据；不开 inferSchema，`score` 是字符串，`AVG` 算不出来。
- **临时视图（TempView）**：`createOrReplaceTempView("student")` 把 DataFrame 登记成一张"表"，之后 SQL 里才能 `FROM student`。旧写法是 `registerTempTable`。
- **API 方式 vs SQL 方式**：同一件事两种写法。API 是 `df.groupBy(...).agg(...)` 链式调用；SQL 是注册视图后 `spark.sql(...)`。本实验按题目要求走 SQL。
- **SaveMode**：写出时对"目录已存在"的策略。默认 `ErrorIfExists`（报错）、`Append`（追加）、`Overwrite`（先删再写）、`Ignore`（跳过）。重跑实验必须用 `Overwrite`。
- **分区数与输出文件数**：`df.write` 默认**每个分区写一个文件**。分组后分区不止一个，就会散出多个 `part-*`；`coalesce(1)` 把分区收敛成 1，输出目录里就只有一个数据文件。

## 4. 完整操作步骤

### Step 1：准备测试数据

```bash
mkdir -p /home/suzuha/sparkdata
cat > /home/suzuha/sparkdata/student.csv << 'EOF'
id,name,course,score
20242093,刘浩宇,Spark,95
20242093,刘浩宇,Hadoop,88
20242093,刘浩宇,Spark,92
20242093,刘浩宇,Hive,90
20240001,王小明,Spark,78
20240002,李华,Hadoop,85
20240003,赵敏,Spark,86
EOF

# 核对文件内容
cat /home/suzuha/sparkdata/student.csv
```

- 干什么：用 heredoc 写一个 1 行列头 + 7 行数据的 CSV，随后 `cat` 回读核对。
- 为什么要自拟数据且必须含本人学号姓名：题目要求结果截图里的学号姓名能红框标出。只放别人名字，统计结果里就没有可标注的身份信息。本人安排 **4 条**记录（95、88、92、90），既满足身份标识，又能让分组统计出现 `cnt=4` 与 `avg_score=91.25` 的对比效果，避免"每人一条、结果全是 1"的无效演示。
- 为什么列名必须是英文：DataFrame 列名用中文会让 SQL 操作无法正常执行，所以列头写 `id,name,course,score`，SQL 别名也一律用 `cnt`、`avg_score`。
- 预期：`cat` 输出上面 8 行（对应报告中的"数据文件"截图）。

### Step 2：启动 spark-shell

```bash
spark-shell --master local[2]
```

- 干什么：以 2 个工作线程在本机启动 Spark 的 Scala 交互环境。
- 预期输出（关键信息）：
  ```
  Spark context Web UI available at http://192.168.88.129:4040
  Spark context available as 'sc' (master = local[2], app id = local-1795183755453).
  Spark session available as 'spark'.
  Welcome to
        ____              __
       / __/__  ___ _____/ /__
      _\ \/ _ \/ _ `/ __/  '_/
     /___/ .__/\_,_/_/ /_/\_\   version 3.5.9
        /_/
  Using Scala version 2.12.18 (Java HotSpot(TM) 64-Bit Server VM, Java 11.0.2)
  scala>
  ```
- 启动后 `sc` 和 `spark` 都已就绪，**不用自己 new**。注意 `app id = local-...` 说明这次是本地模式。

### Step 3：装入数据（CSV → DataFrame）

```scala
val df = spark.read.option("header","true").option("inferSchema","true").csv("file:///home/suzuha/sparkdata/student.csv")
```

- 干什么：读本地 CSV，首行当列名、自动推断类型，返回 `DataFrame`。
- 预期输出（只有结构摘要，没有数据）：
  ```
  df: org.apache.spark.sql.DataFrame = [id: int, name: string ... 2 more fields]
  ```
- ⚠️ **敲完没看到数据不是出错**：shell 只回显 DataFrame 的结构摘要，要看内容得另外 `show()`。
- 路径注意：本地文件 URI 是三个斜杠 `file:///`。
- 两种等价写法：`.csv(路径)` 或 `.format("csv").option(...).load(路径)`。

### Step 4：核对结构（printSchema）与内容（show）

```scala
df.printSchema()
df.show()
```

- `printSchema()` 预期输出：
  ```
  root
   |-- id: integer (nullable = true)
   |-- name: string (nullable = true)
   |-- course: string (nullable = true)
   |-- score: integer (nullable = true)
  ```
- `show()` 预期输出：4 列 7 行表格，与 `student.csv` 逐行一致。
  ```
  +--------+------+------+-----+
  |      id|  name|course|score|
  +--------+------+------+-----+
  |20242093|刘浩宇| Spark|   95|
  |20242093|刘浩宇|Hadoop|   88|
  |20242093|刘浩宇| Spark|   92|
  |20242093|刘浩宇|  Hive|   90|
  |20240001|王小明| Spark|   78|
  |20240002|  李华|Hadoop|   85|
  |20240003|  赵敏| Spark|   86|
  +--------+------+------+-----+
  ```
- **为什么要先 printSchema**：`id`、`score` 是 `integer` 才说明 `inferSchema` 真的生效。若都是 `string`，后面的 `AVG(score)` 就无从谈起。这一步看着多余，其实是所有聚合的前提。

### Step 5：注册临时视图并执行 SQL

```scala
df.createOrReplaceTempView("student")

val result = spark.sql("SELECT id, name, COUNT(*) AS cnt, AVG(score) AS avg_score FROM student GROUP BY id, name ORDER BY avg_score DESC"); result.show()
```

- `createOrReplaceTempView` 只登记元数据，**无任何输出**，回到 `scala>` 即成功。
- `result.show()` 预期输出：
  ```
  +--------+------+---+---------+
  |      id|  name|cnt|avg_score|
  +--------+------+---+---------+
  |20242093|刘浩宇|  4|    91.25|
  |20240003|  赵敏|  1|     86.0|
  |20240002|  李华|  1|     85.0|
  |20240001|王小明|  1|     78.0|
  +--------+------+---+---------+
  result: org.apache.spark.sql.DataFrame = [id: int, name: string ... 2 more fields]
  ```
- 为什么先把 id、name 放进 SELECT：结果里仍要能红框标出本人身份。只 `GROUP BY name` 会丢掉学号；把 `id, name` 同时放进 SELECT 和 GROUP BY，每行自带身份信息，又不影响聚合逻辑。
- 若忘了注册视图，SQL 会报 `Table or view not found: student`。

### Step 6：保存结果并在终端核对

```scala
result.coalesce(1).write.format("csv").mode("overwrite").option("header","true").save("file:///home/suzuha/sparkdata/result")

:quit
```

回到 Linux 终端：

```bash
ls ~/sparkdata/result
cat ~/sparkdata/result/part-*.csv
```

- 预期 `ls` 输出（文件名后半段是随机编号，用通配符匹配）：
  ```
  part-00000-b3da3ccf-696b-4bbc-88e3-54a58f636dcb-c000.csv  _SUCCESS
  ```
- 预期 `cat` 输出（1 行列头 + 4 行数据）：
  ```
  id,name,cnt,avg_score
  20242093,刘浩宇,4,91.25
  20240003,赵敏,1,86.0
  20240002,李华,1,85.0
  20240001,王小明,1,78.0
  ```
- `_SUCCESS` 是作业成功的标记文件（0 字节）。
- 为什么必须 `mode("overwrite")`：SaveMode 默认是 `ErrorIfExists`，目录已存在直接抛异常；`Overwrite` 先删旧数据再写，重跑不会失败。
- 为什么加 `coalesce(1)`：写出的文件数 = 写入时 DataFrame 的分区数。分组后分区不止一个，不合并会散出一堆 part 文件；合并成 1 个便于查看归档。
- 为什么再写 `option("header","true")`：写出侧也有 header 选项，不加的话 CSV 里没有列名行。

## 5. 代码讲解

完整 Scala 程序（报告附录 C）：

```scala
// 一、装入：本地 CSV → DataFrame
val df = spark.read
  .option("header", "true")        // 首行是列名，不是数据
  .option("inferSchema", "true")   // 自动推断列类型
  .csv("file:///home/suzuha/sparkdata/student.csv")

df.printSchema()                   // 核对字段类型
df.show()                          // 核对原始数据

// 二、处理：注册视图 → 标准 SQL
df.createOrReplaceTempView("student")

val result = spark.sql(
  "SELECT id, name, COUNT(*) AS cnt, AVG(score) AS avg_score " +
  "FROM student GROUP BY id, name ORDER BY avg_score DESC"
)
result.show()

// 三、保存：合并分区 → 覆盖写出带表头的 CSV
result.coalesce(1).write
  .format("csv")
  .mode("overwrite")
  .option("header", "true")
  .save("file:///home/suzuha/sparkdata/result")
```

**逐段解释**：

| 语句 | 类别 | 作用 |
|---|---|---|
| `spark.read.option(...).csv(...)` | 装入 | 把外部 CSV 变成带 Schema 的 DataFrame |
| `df.printSchema()` | 查看 | 输出列名与字段类型 |
| `df.show()` | 查看 | 以表格输出前 20 行内容 |
| `createOrReplaceTempView` | 登记 | 让 DataFrame 能被 SQL 以表名引用 |
| `spark.sql(...)` | 处理 | 执行标准 SQL，返回新的 DataFrame |
| `COUNT(*)` / `AVG(score)` | 聚合 | 分组计数、求平均 |
| `GROUP BY id, name` / `ORDER BY ... DESC` | 分组排序 | 按人聚合、按平均分降序 |
| `coalesce(1)` | 分区调整 | 让写出只生成一个数据文件 |
| `write.format(...).mode(...).save(...)` | 保存 | 结果落到本地文件系统 |

**SQL 逐片段拆解**：

| 片段 | 作用 |
|---|---|
| `SELECT id, name` | 输出列保留学号与姓名，便于红框标注 |
| `COUNT(*) AS cnt` | 统计每人的记录条数 |
| `AVG(score) AS avg_score` | 内置平均函数求平均分 |
| `FROM student` | 数据来自刚注册的临时视图 |
| `GROUP BY id, name` | 同一人的多条记录合成一行 |
| `ORDER BY avg_score DESC` | 按平均分倒序 |
| `; result.show()` | 把 SQL 结果打印成表 |

**数据流**：

```
student.csv (1 行列头 + 7 行数据)
  │  spark.read.option(header, inferSchema).csv(file:///)
  ▼
df: DataFrame[id:int, name:string, course:string, score:int]
  │  createOrReplaceTempView("student")
  ▼
临时视图 student
  │  spark.sql(SELECT id,name,COUNT(*) cnt,AVG(score) avg_score ... GROUP BY id,name ORDER BY avg_score DESC)
  ▼
result: DataFrame[id, name, cnt, avg_score]  (4 行)
  │  coalesce(1).write.format("csv").mode("overwrite").option("header","true").save()
  ▼
result/part-00000-....csv + _SUCCESS
```

**自洽验证**：
- 记录数闭合：源文件 7 行 → `cnt` 之和 4+1+1+1 = 7，没有记录在分组时丢失。
- 平均分可手算：95+88+92+90 = 365，365 ÷ 4 = **91.25**，与输出一致。
- 排序：91.25 > 86.0 > 85.0 > 78.0，严格降序。
- 屏幕与磁盘一致：`result.show()` 的四行与 `cat part-*.csv` 的四行逐项相同（加一行表头共 5 行）。

## 6. 截图对照说明

| 报告截图（文档中图片顺序） | 内容转写 |
|---|---|
| 第2张图（image2，数据文件） | `cat > /home/suzuha/sparkdata/student.csv << 'EOF'` 逐行输入 7 条记录后 `EOF`；再 `cat /home/suzuha/sparkdata/student.csv` 回读，输出 `id,name,course,score` 与 7 行数据。 |
| 第3张图（image3，启动 spark-shell） | `Spark context Web UI available at http://192.168.88.129:4040`；`Spark context available as 'sc' (master = local[2], app id = local-1795183755453)`；`Spark session available as 'spark'`；`version 3.5.9`；`Using Scala version 2.12.18 (... Java 11.0.2)`；随后执行 `val df = spark.read...csv("file:///home/suzuha/sparkdata/student.csv")`，回显 `df: org.apache.spark.sql.DataFrame = [id: int, name: string ... 2 more fields]`。 |
| 第4张图（image4，printSchema） | `df.printSchema()` 输出 `root`，四行 `|-- id: integer`、`|-- name: string`、`|-- course: string`、`|-- score: integer`，均 `nullable = true`。 |
| 第5张图（image5，show） | `df.show()` 输出 4 列 7 行表格，行内容与 CSV 完全一致（含 `20242093 刘浩宇` 四条）。 |
| 第6张图（image6，SQL 处理） | `df.createOrReplaceTempView("student")` 无输出；`val result = spark.sql("SELECT id, name, COUNT(*) AS cnt, AVG(score) AS avg_score FROM student GROUP BY id, name ORDER BY avg_score DESC"); result.show()` 输出 4 行：`20242093 刘浩宇 4 91.25`、`20240003 赵敏 1 86.0`、`20240002 李华 1 85.0`、`20240001 王小明 1 78.0`。 |
| 第7张图（image7，保存与核对） | `result.coalesce(1).write.format("csv").mode("overwrite").option("header","true").save("file:///home/suzuha/sparkdata/result")`；`scala> :quit`；`ls ~/sparkdata/result` 显示 `part-00000-b3da3ccf-696b-4bbc-88e3-54a58f636dcb-c000.csv  _SUCCESS`；`cat ~/sparkdata/result/part-*.csv` 输出表头 + 4 行。 |

> 注：文档第1张图（image1）为校徽装饰图，不含操作信息，略。

## 7. 常见报错与排查

### 原文提到过的（报告"遇到的问题及解决方法"表，共 10 条）

| 现象 | 根因 | 解决 |
|---|---|---|
| 读入后首行被当成一条数据 | `header` 默认 false | 加 `option("header","true")` |
| `score` 被当成字符串，无法求平均 | `inferSchema` 默认 false | 加 `option("inferSchema","true")`，并用 `printSchema` 复核 |
| 敲完 read 之后没有任何数据输出 | 得到的是 DataFrame 对象，shell 只回显结构摘要 | 用 `df.show()` 看内容、`df.printSchema()` 看结构 |
| 执行 SQL 报 `Table or view not found` | 未注册临时视图 | 先执行 `df.createOrReplaceTempView("student")` |
| 重跑保存时报目录已存在 | SaveMode 默认 `ErrorIfExists` | 显式写 `mode("overwrite")` |
| 输出目录出现多个 part 文件 | 每个数据分区默认写一个文件 | 保存前 `coalesce(1)` |
| 保存的 CSV 没有列名行 | 写出时未配置 header | 加 `option("header","true")` |
| SQL 别名想写成中文"平均分" | DataFrame 列名不能用中文，否则 SQL 无法正常执行 | 别名改用英文 `cnt`、`avg_score` |
| 输出表格里中文列对不齐 | `show()` 按字符宽度对齐，中文占位与英文不同 | 属显示问题，不影响数据，以 `cat` 出的 CSV 为准 |
| 路径只写两个斜杠 | 本地文件 URI 规范写法是三个斜杠 | 统一 `file:///`，并放大截图核对 |

### 按环境差异推断的（报告未提，供自行排查）

| 现象 | 可能原因 | 处理 |
|---|---|---|
| `inferSchema` 全推断成 string 或 null | 数据里有空行、多余空格、混入非数字字符 | 先 `cat -A` 看隐藏字符，再考虑显式 `schema()` |
| CSV 每个字段挤进一列 | 数据用逗号分隔但读取时改了 `sep` | 默认 `sep` 就是逗号；若数据是制表符要显式 `option("sep","\t")` |
| `coalesce(1)` 后写得极慢 | 全部数据汇聚到一个分区，单点写出 | 小数据演示可用；数据量大时应保留多分区 |
| 保存到 HDFS 路径却写 `file:///` | 混淆本地与 HDFS | 本地三个斜杠 `file:///`，HDFS 用 `hdfs://localhost:9000/...` |
| 4 GB 内存机器上 `spark.sql` 卡住或 OOM | 默认 executor 内存偏大、可用内存不足 | 启动时加 `--driver-memory` 调小（报告未涉及，属环境差异） |

## 8. 自检清单

- [ ] `/home/suzuha/sparkdata/student.csv` 存在，1 行列头 + 7 行数据，逗号分隔
- [ ] 文件含 4 条 `20242093,刘浩宇,...` 记录（身份标识）
- [ ] `spark-shell --master local[2]` 启动后提示符为 `scala>`，显示 Spark 3.5.9 / Scala 2.12.18 / Java 11.0.2
- [ ] `val df = spark.read...` 返回 `DataFrame = [id: int, name: string ... 2 more fields]`
- [ ] `printSchema` 中 `id`、`score` 为 `integer`
- [ ] `df.show()` 输出 4 列 7 行，与源文件一致
- [ ] `createOrReplaceTempView("student")` 无报错
- [ ] SQL 结果 4 行，顺序为 91.25 → 86.0 → 85.0 → 78.0
- [ ] 本人 `cnt=4`、`avg_score=91.25`（365 ÷ 4 手算一致）
- [ ] `cnt` 之和 = 7，与源文件记录数闭合
- [ ] `ls ~/sparkdata/result` 只有一个 `part-*.csv` 和一个 `_SUCCESS`
- [ ] `cat part-*.csv` 输出 5 行（1 行列头 + 4 行数据），与 `result.show()` 逐项相同

## 9. 小结 + 易忘命令速记

**小结**：本实验完整走了一遍"**装入—处理—保存**"。装入靠 `spark.read` + `header`/`inferSchema` 两个默认 false 的选项；处理靠"注册临时视图 + 一条标准 SQL"，`COUNT`、`AVG`、`GROUP BY`、`ORDER BY` 一次写完；保存靠 `coalesce(1).write.mode("overwrite")` 把分布式结果收敛成一个带表头的小 CSV。最值得记住的是四个默认值——`header=false`、`inferSchema=false`、`SaveMode=ErrorIfExists`、分区数决定输出文件数——不处理它们，实验会分别卡在四个不同环节。

**易忘命令速记**：

```bash
# 写测试数据
cat > /home/suzuha/sparkdata/student.csv << 'EOF'
id,name,course,score
20242093,刘浩宇,Spark,95
...
EOF

# 启动
spark-shell --master local[2]
```

```scala
// 装入
val df = spark.read.option("header","true").option("inferSchema","true").csv("file:///home/suzuha/sparkdata/student.csv")
df.printSchema()
df.show()

// 处理
df.createOrReplaceTempView("student")
val result = spark.sql("SELECT id, name, COUNT(*) AS cnt, AVG(score) AS avg_score FROM student GROUP BY id, name ORDER BY avg_score DESC")
result.show()

// 保存
result.coalesce(1).write.format("csv").mode("overwrite").option("header","true").save("file:///home/suzuha/sparkdata/result")
:quit
```

```bash
# 终端核对
ls ~/sparkdata/result
cat ~/sparkdata/result/part-*.csv
```

**与实验8（Spark 安装与 WordCount）的联系**：实验8 用 `sc` + RDD 算子手写词频，字段要自己 `split`；本实验用 `spark` + DataFrame，字段由 Schema 描述，一条 SQL 就完成分组聚合。同一台机器、同一个 Spark，区别只在"用不用 Schema"。与实验7（Hive JDBC）相比，Hive 把 SQL 翻译成 MapReduce，Spark SQL 直接在内存里算，交互式查询快得多。
