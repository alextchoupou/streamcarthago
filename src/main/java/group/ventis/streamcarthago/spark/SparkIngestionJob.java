package group.ventis.streamcarthago.spark;

import group.ventis.streamcarthago.config.DataSourceConfig;
import group.ventis.streamcarthago.config.KafkaConfig;
import group.ventis.streamcarthago.model.TableConfig;
import group.ventis.streamcarthago.model.TableStream;
import group.ventis.streamcarthago.service.OffsetService;
import lombok.RequiredArgsConstructor;
import org.apache.spark.sql.*;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Arrays;
import java.util.concurrent.TimeoutException;

import static org.apache.spark.sql.functions.*;

@Component
@RequiredArgsConstructor
public class SparkIngestionJob {


	public static StreamingQuery start(
			TableConfig config,
			String topic,
			TableStream offset,
			OffsetService offsetService,
			DataSourceConfig dataSourceConfig,
			KafkaConfig kafkaConfig) throws TimeoutException {

		SparkSession spark = SparkSession.builder()
				.appName("PG-To-Kafka-" + config.getTable())
				.master("local[*]")
				.config("spark.ui.enabled", "false")
				.config("spark.sql.shuffle.partitions", "2")
				.config("spark.driver.bindAddress", "0.0.0.0")
				.config("spark.sql.streaming.checkpointLocation",
						"/tmp/spark-checkpoints/" + config.getSchema() + "." + config.getTable())
				.config("spark.local.dir", "/tmp/spark")
				.getOrCreate();

		//spark.sparkContext().setLogLevel("WARN");

		return spark
				.readStream()
				.format("rate") // simulation; ici il faudra JDBC réel
				.load()
				.writeStream()
				.trigger(Trigger.ProcessingTime("5 seconds"))
				.foreachBatch((ignored, batchId) -> {
					TableStream currentOffset = offset != null ? offset : offsetService.getOrInit(config.getSchema(), config.getTable())
							.block();

					if (!currentOffset.isActive()) {
						System.out.println("Stream inactive, skipping batch " + batchId);
						return;
					}

					String sql = String.format("""
                    (
                        SELECT *
                        FROM %s.%s
                        WHERE
                          cdate_ > '%s'
                          OR (cdate_ = '%s' AND pk_ > %d)
                        ORDER BY cdate_, pk_
                    ) t
                    """,
							config.getSchema(),
							config.getTable(),
							currentOffset.getLastCdate(),
							currentOffset.getLastCdate(),
							currentOffset.getLastPk()
					);

					Dataset<Row> df = spark.read()
							.format("jdbc")
							//.option("url", System.getenv("SOURCE_DB_URL"))
							.option("url", dataSourceConfig.url())
							//.option("user", System.getenv("SOURCE_DB_USER"))
							.option("user", dataSourceConfig.user())
							//.option("password", System.getenv("SOURCE_DB_PASSWORD"))
							.option("password", dataSourceConfig.password())
							.option("query", sql)
							.option("fetchsize", "1000")
							.load();

					if (df.isEmpty()) return;

					Column[] valueColumns = Arrays.stream(df.columns())
							.map(functions::col)
							.toArray(Column[]::new);

					Dataset<Row> payload = df
							.withColumn("value", to_json(struct(valueColumns)))
							.selectExpr("CAST(value AS STRING)");

					payload.write()
							.format("kafka")
//							.option("kafka.bootstrap.servers",
//									System.getenv("KAFKA_BOOTSTRAP_SERVERS"))
							.option("kafka.bootstrap.servers", kafkaConfig.bootstrapServers())
							.option("topic", topic)
							.save();

					// mise à jour du dernier offset
					Row lastRow = df.orderBy(col("cdate_").desc(), col("pk_").desc())
							.limit(1)
							.collectAsList()
							.get(0);

					Instant lastCdate = lastRow
							.getTimestamp(lastRow.fieldIndex("cdate_"))
							.toInstant();

					Long lastPk = lastRow.getLong(lastRow.fieldIndex("pk_"));

					offsetService.updateOffset(
							config.getSchema(),
							config.getTable(),
							lastCdate,
							lastPk
					).block();
				})
				.start();
	}

}