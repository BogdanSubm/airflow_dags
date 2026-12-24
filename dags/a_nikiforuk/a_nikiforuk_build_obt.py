from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)
import sys


def to_bool(col):
    value = F.lower(F.trim(col.cast('string')))
    return (
        F.when(value.isin('true', '1'), F.lit(True))
        .when(value.isin('false', '0'), F.lit(False))
    )


def to_datetime(col):
    raw = F.trim(col.cast('string'))
    parsed = F.coalesce(
        F.when(
            raw.rlike('^[0-9]{10}$'),
            F.to_timestamp(F.from_unixtime(raw.cast('long'))),
        ),
        F.when(
            raw.rlike('^[0-9]{13}$'),
            F.to_timestamp(F.from_unixtime(raw.cast('long') / 1000)),
        ),
        F.to_timestamp(raw, 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX'),
        F.to_timestamp(raw, 'yyyy-MM-dd HH:mm:ss'),
        F.to_timestamp(raw, "yyyy-MM-dd'T'HH:mm:ss'Z'"),
        F.to_timestamp(raw, "yyyy-MM-dd'T'HH:mm:ssXXX"),
        F.to_timestamp(raw),
    )
    return F.date_format(parsed, 'yyyy-MM-dd HH:mm:ss')


def main():
    pg_host = sys.argv[1]
    pg_port = sys.argv[2]
    pg_user = sys.argv[3]
    pg_password = sys.argv[4]

    spark = (
        SparkSession.builder
        .appName('a_nikiforuk_citybikes_obt')
        .config('spark.sql.session.timeZone', 'UTC')
        .config('spark.sql.legacy.timeParserPolicy', 'CORRECTED')
        .getOrCreate()
    )

    jdbc_url = f'jdbc:postgresql://{pg_host}:{pg_port}/etl'
    jdbc_props = {
        'user': pg_user,
        'password': pg_password,
        'driver': 'org.postgresql.Driver',
    }

    networks = spark.read.jdbc(jdbc_url, 'a_nikiforuk_networks', properties=jdbc_props)
    stations = spark.read.jdbc(jdbc_url, 'a_nikiforuk_stations', properties=jdbc_props)

    location_schema = StructType([
        StructField('latitude', DoubleType(), True),
        StructField('longitude', DoubleType(), True),
        StructField('city', StringType(), True),
        StructField('country', StringType(), True),
    ])

    extra_schema = StructType([
        StructField('renting', StringType(), True),
        StructField('returning', StringType(), True),
        StructField('last_updated', StringType(), True),
        StructField('slots', IntegerType(), True),
        StructField('ebikes', IntegerType(), True),
        StructField('has_ebikes', BooleanType(), True),
        StructField('payment', ArrayType(StringType()), True),
        StructField('payment-terminal', BooleanType(), True),
        StructField('address', StringType(), True),
        StructField('post_code', StringType(), True),
    ])

    networks_flat = (
        networks
        .withColumn('location_json', F.from_json(F.col('location').cast('string'), location_schema))
        .withColumn('company_arr', F.from_json(F.col('company').cast('string'), ArrayType(StringType())))
        .select(
            F.trim(F.col('id')).alias('network_id'),
            F.trim(F.col('name')).alias('network_name'),
            F.col('location_json.latitude').cast(DoubleType()).alias('network_latitude'),
            F.col('location_json.longitude').cast(DoubleType()).alias('network_longitude'),
            F.trim(F.col('location_json.city')).alias('network_city'),
            F.trim(F.col('location_json.country')).alias('network_country'),
            F.col('company_arr').alias('network_company'),
            F.trim(F.col('system')).alias('network_system'),
        )
        .withColumn(
            'companies_count',
            F.when(F.col('network_company').isNull(), F.lit(0))
            .otherwise(F.size(F.col('network_company')))
            .cast(IntegerType()),
        )
    )

    stations_flat = (
        stations
        .withColumn('extra_json', F.from_json(F.col('extra').cast('string'), extra_schema))
        .select(
            F.trim(F.col('network_id')).alias('network_id'),
            F.trim(F.col('name')).alias('station_name'),
            F.col('latitude').cast(DoubleType()).alias('station_latitude'),
            F.col('longitude').cast(DoubleType()).alias('station_longitude'),
            to_datetime(F.col('timestamp')).alias('station_timestamp'),
            F.col('free_bikes').cast(IntegerType()).alias('station_free_bikes'),
            F.col('empty_slots').cast(IntegerType()).alias('station_empty_slots'),
            to_bool(F.col('extra_json.renting')).alias('station_extra_renting'),
            to_bool(F.col('extra_json.returning')).alias('station_extra_returning'),
            to_datetime(F.col('extra_json.last_updated')).alias('station_extra_last_updated'),
            F.col('extra_json.slots').cast(IntegerType()).alias('station_extra_slots'),
            F.col('extra_json.ebikes').cast(IntegerType()).alias('station_extra_ebikes'),
            F.col('extra_json.has_ebikes').alias('station_extra_has_ebikes'),
            F.col('extra_json.payment').alias('station_extra_payment'),
            F.col('extra_json.`payment-terminal`').alias('station_extra_payment_terminal'),
            F.trim(F.col('extra_json.address')).alias('station_extra_address'),
            F.trim(F.col('extra_json.post_code')).alias('station_extra_post_code'),
        )
    )

    obt = (
        networks_flat
        .join(stations_flat, on='network_id', how='left')
        .withColumn(
            'network_station',
            F.concat_ws('/', F.col('network_name'), F.col('station_name')),
        )
        .select(
            'network_id',
            'network_name',
            'network_latitude',
            'network_longitude',
            'network_city',
            'network_country',
            'network_company',
            'network_system',
            'companies_count',
            'station_name',
            'station_latitude',
            'station_longitude',
            'station_timestamp',
            'station_free_bikes',
            'station_empty_slots',
            'station_extra_renting',
            'station_extra_returning',
            'station_extra_last_updated',
            'station_extra_slots',
            'station_extra_ebikes',
            'station_extra_has_ebikes',
            'station_extra_payment',
            'station_extra_payment_terminal',
            'station_extra_address',
            'station_extra_post_code',
            'network_station',
        )
    )

    obt.write.mode('overwrite').parquet('/user/a_nikiforuk/dm')
    spark.stop()


if __name__ == '__main__':
    main()
