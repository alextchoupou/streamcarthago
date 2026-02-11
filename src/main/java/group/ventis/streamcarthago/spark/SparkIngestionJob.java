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

import java.sql.Timestamp;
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

		// Source factice pour déclencher foreachBatch
		Dataset<Row> triggerStream = spark.readStream()
				.format("rate")
				.option("rowsPerSecond", 1)
				.load();

		return triggerStream
				.writeStream()
				.trigger(Trigger.ProcessingTime("5 seconds"))
				.foreachBatch((batchDf, batchId) -> {
					TableStream currentOffset = offset != null ? offset : offsetService.getOrInit(config.getSchema(), config.getTable())
							.block();

					if (!currentOffset.isActive()) {
						System.out.println("Stream inactive, skipping batch " + batchId);
						return;
					}

					String sql = String.format("""
                        SELECT *
                        FROM %s.%s
                        WHERE
                          cdate_ > '%s'
                          OR (cdate_ = '%s' AND pk_ > %d)
                        ORDER BY cdate_, pk_
                    """,
							config.getSchema(),
							config.getTable(),
							currentOffset.getLastCdate(),
							currentOffset.getLastCdate(),
							currentOffset.getLastPk()
					);

					Dataset<Row> df = spark.read()
							.format("jdbc")
							.option("url", dataSourceConfig.url())
							.option("user", dataSourceConfig.user())
							.option("password", dataSourceConfig.password())
							.option("query", sql)
							.option("fetchsize", "1000")
							.load();

					if (df.isEmpty()) {
						System.out.println("Batch " + batchId + " is empty, skipping write.");
						return;
					}

					// mise à jour du dernier offset
					Row lastRow = df
							.select("cdate_", "pk_")
							.orderBy(col("cdate_").desc(), col("pk_").desc())
							.limit(1)
							.first();

					Timestamp lastCdateSql = lastRow.getAs("cdate_");
					Instant lastCdate = (lastCdateSql != null)
							? lastCdateSql.toInstant()
							: currentOffset.getLastCdate();

					Long lastPkValue = lastRow.getAs("pk_");
					Long lastPk = (lastPkValue != null)
							? lastPkValue
							: currentOffset.getLastPk();

					if (lastCdate.equals(currentOffset.getLastCdate()) &&
							lastPk.equals(currentOffset.getLastPk())) {
						System.out.println("No offset progression, skipping batch " + batchId);
						return;
					}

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

					offsetService.updateOffset(
							config.getSchema(),
							config.getTable(),
							lastCdate,
							lastPk
					).block();
					System.out.println("\n" + " ----------------------------------------------");
					System.out.println("Batch " + batchId + " processed: lastCdate=" + lastCdate + ", lastPk=" + lastPk);
					System.out.println("\n"+ " ----------------------------------------------");

				})
				.outputMode("append")
				.option("checkpointLocation", "/tmp/spark-checkpoints/" + config.getSchema() + "." + config.getTable())
				.start();
	}


}