#!/usr/bin/env bash
# Task 1: how HDFS splits a file into blocks and what happens when a DataNode fails.
# Run after notebook 01 (it creates data/one_month.csv). Takes about 10 minutes.
cd "$(dirname "$0")"
nn="docker compose exec -T namenode"
JMX='http://localhost:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystem'
FIELDS='NumLiveDataNodes|NumDeadDataNodes|StaleDataNodes|UnderReplicatedBlocks|PendingReplicationBlocks|ExcessBlocks|MissingBlocks'

say()   { echo "$(date +%T) $*"; }
state() { say $(curl -s "$JMX" | grep -E "\"($FIELDS)\"" | tr -d ' ",' | tr ':' '='); }
watch() { for i in $(seq "$1"); do state; sleep 1; done; }        # cluster state every second
md5()   { $nn bash -c "hdfs dfs -cat /raw/one_month.csv | md5sum"; }

# 1. The same file with 64 MB blocks (cluster default) and with 128 MB blocks
{
  $nn hdfs dfs -mkdir -p /raw
  $nn hdfs dfs -put -f /data-local/one_month.csv /raw/one_month.csv
  $nn hdfs dfs -D dfs.blocksize=134217728 -put -f /data-local/one_month.csv /raw/one_month_128m.csv
  $nn hdfs fsck /raw/one_month.csv -files -blocks -locations
  $nn hdfs fsck /raw/one_month_128m.csv -files -blocks -locations
  $nn hdfs dfsadmin -report                                        # IP address -> DataNode name
} > results/task1_blocks.txt 2>&1

# 2. Stop a DataNode, wait until its blocks are copied to the other nodes, bring it back
{
  echo "md5 before: $(md5)"
  say "STOP datanode2"
  docker compose stop datanode2
  watch 200
  $nn hdfs fsck / | grep -E "Status|Under-replicated|Missing blocks"
  echo "md5 with node down: $(md5)"

  say "setrep -w 3"                                                # 3 copies on 2 live nodes: never completes
  $nn timeout 60 hdfs dfs -setrep -w 3 /raw/one_month_128m.csv
  echo
  state

  say "START datanode2"
  docker compose start datanode2
  watch 60
  echo "md5 after return: $(md5)"

  say "setrep 2"                                                   # back to 2 copies: the third ones are deleted
  $nn hdfs dfs -setrep 2 /raw/one_month_128m.csv
  watch 30
} 2>/dev/null | tee results/task1_failover.log
