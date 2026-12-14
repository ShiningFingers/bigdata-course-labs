#!/bin/bash
set -e
KAFKA=~/kafka_2.11-2.0.0
ZK=localhost:2181
BROKER=localhost:9092

echo "===== 1. 创建 4 个 topic ====="
for t in kyc_daily kyc_doc_type kyc_doc_result kyc_face_result; do
  $KAFKA/bin/kafka-topics.sh --create --zookeeper $ZK \
    --replication-factor 1 --partitions 1 --topic $t || true
done

echo "===== 2. 确认 topic 列表 ====="
$KAFKA/bin/kafka-topics.sh --list --zookeeper $ZK

echo "===== 3. 按目录分别灌入 ====="
feed() {
  local dir=$1 topic=$2
  local f
  f=$(ls ~/kyc_out/$dir/part-*.json | head -1)
  echo "  $dir -> $topic  ($(wc -l < "$f") 行)"
  cat "$f" | $KAFKA/bin/kafka-console-producer.sh \
      --broker-list $BROKER --topic $topic > /dev/null 2>&1
}

feed daily       kyc_daily
feed doc_type    kyc_doc_type
feed doc_result  kyc_doc_result
feed face_result kyc_face_result

echo "===== 完成 ====="
