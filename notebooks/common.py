"""Shared by all notebooks: variant 4 parameters, Spark session, timing helpers."""
import contextlib, glob, io, json, os, re, statistics, time, urllib.request
import pyspark
from pyspark.sql import SparkSession, functions as F, types as T

# ---- variant 4: Yellow Taxi 2019, January-June ------------------------------
YEAR, MONTHS = 2019, range(1, 7)
DATE_COL = 'tpep_pickup_datetime'
PERIOD = ('2019-01-01', '2019-06-30')
Q2_COL = 'total_amount'
D1, D2 = '2019-02-04', '2019-02-10'     # Q3 interval
N_SMALL = 5000                          # task 4: number of small files
TARGET_FILE = 256 * 1024 * 1024         # task 4: compaction target
SMALL_MONTH = 2                         # February, because the Q3 interval is inside it

# ---- paths -------------------------------------------------------------------
HDFS = 'hdfs://namenode:8020/bench'
S3 = 's3a://bench'
SOURCE = f'{HDFS}/_source'              # prepared dataset written by notebook 01
SRC_DIR = '/home/jovyan/data/src'
RES = '/home/jovyan/results'

HADOOP_AWS = '3.5.0'                    # must equal the Hadoop version bundled with Spark
DRIVER_MEM = os.environ.get('SPARK_DRIVER_MEMORY', '8g')


# ---- Spark session (Listing 8) -----------------------------------------------
def get_spark(app):
    v = pyspark.__version__
    spark = (SparkSession.builder.appName(app).master('local[*]')
        .config('spark.driver.memory', DRIVER_MEM)
        .config('spark.jars.packages',
                f'org.apache.spark:spark-avro_2.13:{v},org.apache.hadoop:hadoop-aws:{HADOOP_AWS}')
        .config('spark.sql.session.timeZone', 'UTC')     # to_date must not shift trips across midnight
        .config('spark.hadoop.fs.defaultFS', 'hdfs://namenode:8020')
        .config('spark.hadoop.dfs.replication', '2')
        .config('spark.hadoop.fs.s3a.endpoint', 'http://minio:9000')
        .config('spark.hadoop.fs.s3a.access.key', 'minioadmin')
        .config('spark.hadoop.fs.s3a.secret.key', 'minioadmin123')
        .config('spark.hadoop.fs.s3a.path.style.access', 'true')
        .config('spark.hadoop.fs.s3a.connection.ssl.enabled', 'false')
        # the default S3A stream of Hadoop 3.5 prefetches off-heap and got Spark OOM-killed on CSV
        .config('spark.hadoop.fs.s3a.input.stream.type', 'classic')
        .config('spark.driver.extraJavaOptions', '-XX:MaxDirectMemorySize=2g')
        .getOrCreate())
    hv = spark._jvm.org.apache.hadoop.util.VersionInfo.getVersion()
    assert hv == HADOOP_AWS, f'set HADOOP_AWS = {hv!r} in common.py'
    print('Spark', v, '| Hadoop', hv, '| cores', os.cpu_count())
    return spark


def ensure_bucket(name='bench'):
    import boto3
    s3 = boto3.client('s3', endpoint_url='http://minio:9000',
                      aws_access_key_id='minioadmin', aws_secret_access_key='minioadmin123')
    if name not in [b['Name'] for b in s3.list_buckets().get('Buckets', [])]:
        s3.create_bucket(Bucket=name)


def check_cluster():
    """Stop if a DataNode has died: timings taken on a degraded cluster are not comparable."""
    url = 'http://namenode:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystem'
    state = json.load(urllib.request.urlopen(url))['beans'][0]
    live, stale = state['NumLiveDataNodes'], state['StaleDataNodes']
    print(time.strftime('%H:%M:%S'), 'live DataNodes:', live, '| stale:', stale)
    assert live == 3 and stale == 0, 'a DataNode is down: restart it and repeat the measurements'


# ---- files -------------------------------------------------------------------
def env_info(spark):
    return dict(spark=pyspark.__version__, hadoop=HADOOP_AWS, cores=os.cpu_count(), driver_memory=DRIVER_MEM,
                mem_total_gb=round(os.sysconf('SC_PAGE_SIZE') * os.sysconf('SC_PHYS_PAGES') / 2**30, 1))


def dump(obj, name):
    with open(f'{RES}/{name}', 'w') as f:
        json.dump(obj, f, indent=1, default=str)


def _summary(spark, path):
    jp = spark._jvm.org.apache.hadoop.fs.Path(path)
    return jp.getFileSystem(spark._jsc.hadoopConfiguration()).getContentSummary(jp)


def path_size(spark, path):
    """(bytes, number of files) of a directory, for hdfs:// and s3a://. _SUCCESS is counted as a file."""
    s = _summary(spark, path)
    return s.getLength(), s.getFileCount()


def dir_count(spark, path):
    return _summary(spark, path).getDirectoryCount()


def save_schema(df):
    with open(f'{RES}/schema.json', 'w') as f:
        f.write(df.schema.json())


# ---- queries and timing (Listing 11) -----------------------------------------
def reader(spark, fmt, path):
    r = spark.read.format(fmt)
    if fmt in ('csv', 'json'):                           # explicit schema instead of inferSchema
        r = r.schema(T.StructType.fromJson(json.load(open(f'{RES}/schema.json'))))
    if fmt == 'csv':
        r = r.option('header', True)
    return r.load(path)


def q3_filter(d):
    """Date filter. Spark prunes month/year directories only if the partition column is filtered too."""
    cond = F.col('pickup_date').between(D1, D2)
    if 'pickup_month' in d.columns:
        cond &= F.col('pickup_month').between(D1[:7], D2[:7])
    if 'pickup_year' in d.columns:
        cond &= F.col('pickup_year').between(int(D1[:4]), int(D2[:4]))
    return d.where(cond)


QUERIES = {
    'Q1': lambda d: d.write.format('noop').mode('overwrite').save(),
    'Q2': lambda d: d.select(F.avg(Q2_COL)).collect(),
    'Q3': lambda d: q3_filter(d).agg(F.count('*'), F.sum(Q2_COL)).collect(),
}


def bench(spark, fmt, path, q, runs=3):
    """One warm-up run, then `runs` timed runs; the DataFrame is recreated every time."""
    QUERIES[q](reader(spark, fmt, path))
    ts = []
    for _ in range(runs):
        spark.catalog.clearCache()
        t0 = time.perf_counter()
        QUERIES[q](reader(spark, fmt, path))
        ts.append(round(time.perf_counter() - t0, 3))
    return dict(median_s=statistics.median(ts), min_s=min(ts), max_s=max(ts), runs=ts)


# ---- what the Spark UI shows for the last query --------------------------------
def last_query_metrics(spark):
    """Number of tasks and the scan metrics of the last query, from the Spark UI REST API."""
    sc = spark.sparkContext
    api = f'http://localhost:{sc.uiWebUrl.rsplit(":", 1)[1]}/api/v1/applications/{sc.applicationId}'
    get = lambda path: json.load(urllib.request.urlopen(f'{api}/{path}'))
    query = max(get('sql?details=true&length=1000'), key=lambda e: e['id'])
    scan = {m['name']: m['value'] for n in query['nodes'] if n['nodeName'].startswith('Scan') for m in n['metrics']}
    jobs = [j for j in get('jobs') if j['jobId'] in query['successJobIds']]
    stages = {s for j in jobs for s in j['stageIds']}
    return {'tasks': sum(j['numTasks'] for j in jobs),
            'input_mb': round(sum(s['inputBytes'] for s in get('stages') if s['stageId'] in stages) / 2**20, 1),  # really read
            'files read': scan.get('number of files read'),
            'size of files read': scan.get('size of files read'),
            'rows from scan': scan.get('number of output rows'),
            'partitions read': scan.get('number of partitions read')}


def explain_str(df):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(mode='formatted')
    return buf.getvalue()
