package com.lhy.kyc;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import static org.apache.spark.sql.functions.sum;

public class KycAnalysis {

    // 校验函数：统计cnt总和，预期等于30000
    private static void check(String name, Dataset<Row> df) {
        long total = df.agg(sum("cnt")).first().getLong(0);
        System.out.println(">>> " + name + " 行数=" + df.count() + " cnt合计=" + total);
    }

    public static void main(String[] args) {
        SparkSession spark = SparkSession.builder()
                .appName("KYC Analysis")
                // 提交到虚拟机spark‑submit运行，下面这行必须注释
                //.master("local[*]")
                .enableHiveSupport()
                .getOrCreate();

        // 设置日志级别，减少控制台大量无关日志刷屏
        spark.sparkContext().setLogLevel("ERROR");

        // 输出路径：虚拟机本地home目录，对应 suzuha@lhy 的 /home/suzuha/kyc_out
        String OUT = "file:///home/suzuha/kyc_out";

        // 任务1：证件文档校验结果分布（饼图数据源）
        Dataset<Row> r1 = spark.sql(
                "SELECT doc_result AS result, COUNT(*) AS cnt " +
                        "FROM kyc_wide GROUP BY doc_result");

        // 对照：人脸校验结果分布（报告表格使用，不出图）
        Dataset<Row> r1b = spark.sql(
                "SELECT face_result AS result, COUNT(*) AS cnt " +
                        "FROM kyc_wide GROUP BY face_result");

        // 任务2：按日期统计每日记录数（折线图数据源，时间趋势）
        Dataset<Row> r2 = spark.sql(
                "SELECT event_date, COUNT(*) AS cnt " +
                        "FROM kyc_wide GROUP BY event_date ORDER BY event_date");

        // 任务3：证件类型统计，NULL/空值统一转为“未填写”（柱状图数据源）
        Dataset<Row> r3 = spark.sql(
                "SELECT doc_type, COUNT(*) AS cnt FROM (" +
                        "  SELECT CASE WHEN document_type IS NULL OR TRIM(document_type) = '' " +
                        "              THEN '未填写' ELSE document_type END AS doc_type " +
                        "  FROM kyc_wide" +
                        ") t GROUP BY doc_type ORDER BY cnt DESC");


        // 控制台打印预览结果，方便看输出
        r1.show(false);
        r1b.show(false);
        r2.show(200);
        r3.show(false);

        // 执行数据校验，打印cnt合计，全部要等于30000
        check("doc_result", r1);
        check("face_result", r1b);
        check("daily", r2);
        check("doc_type", r3);

        // coalesce(1) 输出为单个json文件；overwrite 覆盖旧结果文件夹
        r1.coalesce(1).write().format("json").mode("overwrite").save(OUT + "/doc_result");
        r1b.coalesce(1).write().format("json").mode("overwrite").save(OUT + "/face_result");
        r2.coalesce(1).write().format("json").mode("overwrite").save(OUT + "/daily");
        r3.coalesce(1).write().format("json").mode("overwrite").save(OUT + "/doc_type");

        spark.stop();
    }
}
