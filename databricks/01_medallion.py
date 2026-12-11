# Databricks notebook source
# MAGIC %md
# MAGIC # Avionyx AI — Flight data engineering
# MAGIC Upload only flights.csv to a Unity Catalog Volume. Set the widgets to a writable catalog/schema and the file path. Run all. Tables are overwritten within the selected dedicated schema.

# COMMAND ----------
import re
from pyspark.sql import functions as F, Window

CAUSES = ['AIR_SYSTEM_DELAY','SECURITY_DELAY','AIRLINE_DELAY','LATE_AIRCRAFT_DELAY','WEATHER_DELAY']
REQUIRED = ['YEAR','MONTH','DAY','AIRLINE','FLIGHT_NUMBER','ORIGIN_AIRPORT','DESTINATION_AIRPORT','SCHEDULED_DEPARTURE','DEPARTURE_DELAY','ARRIVAL_DELAY','CANCELLED','DIVERTED'] + CAUSES

def transform(bronze):
    """Project and validate; preserve signed delays and nullable cause columns."""
    df = bronze
    for name in REQUIRED:
        df = df.withColumn(name, F.trim(F.col(name).cast('string')))
    for name in ['YEAR','MONTH','DAY','FLIGHT_NUMBER','SCHEDULED_DEPARTURE','CANCELLED','DIVERTED']:
        df = df.withColumn(name.lower()+'_n', F.when(F.col(name).rlike(r'^[+-]?\d+(\.0+)?$'), F.expr(f'try_cast(`{name}` as int)')).otherwise(F.lit(None).cast('int')))
    for name in ['DEPARTURE_DELAY','ARRIVAL_DELAY']+CAUSES:
        nullish = F.col(name).isNull() | F.upper(F.col(name)).isin('','NA','N/A','NULL','NAN','?')
        df = df.withColumn(name.lower()+'_n', F.when(~nullish,F.expr(f'try_cast(`{name}` as double)')))
        df = df.withColumn(name.lower()+'_bad', ~nullish & (~F.col(name).rlike(r'^[+-]?\d+(\.\d+)?([eE][+-]?\d+)?$') | F.col(name.lower()+'_n').isNull() | (F.abs(F.col(name.lower()+'_n'))>100000)))
    df = df.withColumn('flight_date',F.expr("try_cast(concat(year_n, '-', lpad(month_n,2,'0'), '-', lpad(day_n,2,'0')) as date)"))
    for name in ['AIRLINE','ORIGIN_AIRPORT','DESTINATION_AIRPORT']:
        df = df.withColumn(name, F.upper(F.col(name)))
    invalid_date = F.col('flight_date').isNull() | ~F.col('year_n').between(1987,2100) | ~F.col('month_n').between(1,12) | ~F.col('day_n').between(1,31)
    invalid_code = ~F.coalesce(F.col('AIRLINE').rlike('^[A-Z0-9]{2,12}$'),F.lit(False)) | ~F.coalesce(F.col('ORIGIN_AIRPORT').rlike('^[A-Z0-9]{2,12}$'),F.lit(False)) | ~F.coalesce(F.col('DESTINATION_AIRPORT').rlike('^[A-Z0-9]{2,12}$'),F.lit(False))
    hh=F.col('scheduled_departure_n')
    invalid_time=hh.isNull() | ~hh.between(0,2400) | ((hh!=2400)&(hh%100>=60))
    invalid_flags=F.col('cancelled_n').isNull() | F.col('diverted_n').isNull() | ~F.col('cancelled_n').isin(0,1) | ~F.col('diverted_n').isin(0,1) | (F.col('cancelled_n')+F.col('diverted_n')>1)
    badnum=F.lit(False)
    for name in ['DEPARTURE_DELAY','ARRIVAL_DELAY']+CAUSES:
        badnum=badnum | F.coalesce(F.col(name.lower()+'_bad'),F.lit(False))
        if name in CAUSES: badnum=badnum | F.coalesce(F.col(name.lower()+'_n')<0,F.lit(False))
    df=df.withColumn('rejection',F.when(invalid_date,'Invalid flight date').when(invalid_code,'Invalid code').when(F.col('flight_number_n').isNull()|~F.col('flight_number_n').between(1,99999),'Invalid flight number').when(invalid_time,'Invalid scheduled time').when(invalid_flags,'Invalid cancellation/diversion flags').when(badnum,'Invalid delay or cause'))
    valid=df.filter(F.col('rejection').isNull())
    invalid=df.filter(F.col('rejection').isNotNull())
    eligible=(F.col('cancelled_n')==0)&(F.col('diverted_n')==0)&F.col('arrival_delay_n').isNotNull()
    complete=F.lit(True); cause_sum=F.lit(0.0)
    for name in CAUSES:
        c=F.col(name.lower()+'_n');complete=complete & c.isNotNull();cause_sum=cause_sum+c
    valid=valid.withColumn('eligible',eligible).withColumn('late',eligible & F.coalesce(F.col('arrival_delay_n')>=15,F.lit(False))).withColumn('route',F.concat_ws(' → ','ORIGIN_AIRPORT','DESTINATION_AIRPORT')).withColumn('scheduled_hour',F.floor(F.col('scheduled_departure_n')/100)%24).withColumn('cause_total',cause_sum).withColumn('cause_status',F.when(~F.col('late'),'NOT_APPLICABLE').when(~complete,'INCOMPLETE').when(F.abs(cause_sum-F.col('arrival_delay_n'))<=1,'MATCHED').otherwise('MISMATCH'))
    return valid,invalid

# COMMAND ----------
def build(spark, path, prefix, fmt='delta'):
    # prefix must identify a dedicated schema, e.g. main.avionyx. No raw files are overwritten.
    if not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?',prefix): raise ValueError('Invalid schema identifier')
    spark.sql(f'CREATE SCHEMA IF NOT EXISTS {prefix}')
    def persist(df,name):
        df.write.format(fmt).mode('overwrite').option('overwriteSchema','true').saveAsTable(f'{prefix}.{name}')
        return spark.table(f'{prefix}.{name}')
    raw=spark.read.option('header',True).option('mode','FAILFAST').csv(path)
    missing=set(REQUIRED)-set(raw.columns)
    if missing: raise ValueError(f'Missing columns: {sorted(missing)}')
    bronze=persist(raw.withColumn('_ingested_at',F.current_timestamp()).withColumn('_source_file',F.lit(path)),'bronze_flights')
    valid,invalid=transform(bronze)
    silver=persist(valid,'silver_flights'); rejected=persist(invalid,'silver_rejected')
    received,accepted,bad=bronze.count(),silver.count(),rejected.count()
    assert received==accepted+bad, 'Source count reconciliation failed'
    # Identical projected rows are observations to review, not automatically removed.
    duplicates=silver.groupBy(*REQUIRED).count().filter('count > 1')
    persist(duplicates,'gold_repeat_review')
    silver.createOrReplaceTempView('avionyx_silver')
    fact=persist(spark.sql('''SELECT flight_date, AIRLINE AS carrier, route, ORIGIN_AIRPORT AS origin, DESTINATION_AIRPORT AS destination,
       flight_number_n AS flight_number, scheduled_hour, cancelled_n AS cancelled, diverted_n AS diverted,
       eligible, late, departure_delay_n AS departure_delay, arrival_delay_n AS arrival_delay, cause_total, cause_status,
       air_system_delay_n, security_delay_n, airline_delay_n, late_aircraft_delay_n, weather_delay_n
       FROM avionyx_silver'''),'gold_fact_flights')
    persist(fact.select('carrier').distinct(),'gold_dim_carrier'); persist(fact.select('flight_date').distinct().withColumn('month',F.date_format('flight_date','yyyy-MM')),'gold_dim_date')
    fact.createOrReplaceTempView('avionyx_fact')
    carriers=spark.sql('''WITH metrics AS (
      SELECT carrier, COUNT(*) flights, SUM(cancelled) cancelled, SUM(CASE WHEN eligible THEN 1 ELSE 0 END) eligible_arrivals,
       SUM(CASE WHEN late THEN 1 ELSE 0 END) late_arrivals, AVG(CASE WHEN eligible THEN arrival_delay END) avg_arrival_delay
      FROM avionyx_fact GROUP BY carrier
      ) SELECT *, 100.0 * try_divide(eligible_arrivals-late_arrivals,eligible_arrivals) AS on_time_pct,
      DENSE_RANK() OVER (ORDER BY CASE WHEN eligible_arrivals>=30 THEN try_divide(eligible_arrivals-late_arrivals,eligible_arrivals) END DESC NULLS LAST) AS punctuality_rank
      FROM metrics''')
    persist(carriers,'gold_carriers')
    persist(spark.sql('''WITH monthly AS (SELECT d.month, COUNT(*) flights, SUM(CASE WHEN f.late THEN 1 ELSE 0 END) delayed
      FROM avionyx_fact f JOIN '''+prefix+'''.gold_dim_date d ON f.flight_date=d.flight_date GROUP BY d.month)
      SELECT *, SUM(flights) OVER(ORDER BY month ROWS UNBOUNDED PRECEDING) AS cumulative_flights FROM monthly'''),'gold_monthly')
    persist(spark.sql('''SELECT carrier,route,COUNT(*) flights,SUM(CASE WHEN eligible THEN 1 ELSE 0 END) eligible_arrivals,
      SUM(CASE WHEN late THEN 1 ELSE 0 END) late_arrivals,AVG(CASE WHEN eligible THEN arrival_delay END) avg_arrival_delay
      FROM avionyx_fact GROUP BY carrier,route'''),'gold_routes')
    persist(fact.groupBy('cause_status').count(),'gold_reconciliation')
    persist(rejected.groupBy('rejection').count(),'gold_quality')
    persist(spark.createDataFrame([(received,accepted,bad,True)],'received long, accepted long, rejected long, balanced boolean').withColumn('run_at',F.current_timestamp()),'gold_audit')
    # Historical model: use only prior months, evaluate on Oct-Dec 2015.
    train=fact.filter("eligible AND flight_date >= '2015-01-01' AND flight_date < '2015-10-01'")
    test=fact.filter("eligible AND flight_date >= '2015-10-01' AND flight_date < '2016-01-01'")
    if train.count() and test.count():
        global_rate=train.agg(F.avg(F.col('late').cast('double'))).first()[0]
        route_model=train.groupBy('carrier','route').agg(F.count('*').alias('route_n'),F.avg(F.col('late').cast('double')).alias('route_p'))
        carrier_model=train.groupBy('carrier').agg(F.count('*').alias('carrier_n'),F.avg(F.col('late').cast('double')).alias('carrier_p'))
        scored=test.join(route_model,['carrier','route'],'left').join(carrier_model,'carrier','left').withColumn('probability',F.when(F.col('route_n')>=30,F.col('route_p')).when(F.col('carrier_n')>=30,F.col('carrier_p')).otherwise(F.lit(global_rate)))
        persist(scored.agg(F.count('*').alias('test_count'),F.avg((F.col('probability')-F.col('late').cast('double'))**2).alias('brier'),F.avg((F.lit(global_rate)-F.col('late').cast('double'))**2).alias('baseline_brier')),'gold_model_evaluation')
    else:
        persist(spark.createDataFrame([(0,None,None)],'test_count long, brier double, baseline_brier double'),'gold_model_evaluation')
    return {'received':received,'accepted':accepted,'rejected':bad}

# COMMAND ----------
# In a Databricks notebook the existing Spark session and dbutils are provided.
if 'dbutils' in globals():
    dbutils.widgets.text('csv_path','/Volumes/main/avionyx/input/flights.csv')
    dbutils.widgets.text('schema','main.avionyx')
    print(build(spark,dbutils.widgets.get('csv_path'),dbutils.widgets.get('schema')))
    display(spark.table(dbutils.widgets.get('schema')+'.gold_carriers'))
    display(spark.table(dbutils.widgets.get('schema')+'.gold_audit'))
