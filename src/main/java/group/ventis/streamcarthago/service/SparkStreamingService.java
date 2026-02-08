package group.ventis.streamcarthago.service;

import group.ventis.streamcarthago.config.DataSourceConfig;
import group.ventis.streamcarthago.config.KafkaConfig;
import group.ventis.streamcarthago.model.TableConfig;
import group.ventis.streamcarthago.spark.SparkIngestionJob;
import lombok.RequiredArgsConstructor;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Service
@RequiredArgsConstructor
public class SparkStreamingService {

	private final OffsetService offsetService;
	private final DataSourceConfig dataSourceConfig;
	private final KafkaConfig kafkaConfig;

	// Map TableID -> Spark StreamingQuery
	private final Map<String, StreamingQuery> runningJobs = new ConcurrentHashMap<>();

	public synchronized Mono<Void> start(TableConfig config) {
		String jobId = config.getSchema() + "." + config.getTable();

		if (runningJobs.containsKey(jobId)) {
			return Mono.error(new IllegalStateException(
					"Streaming already running for " + jobId));
		}

		String topic = jobId;

		return offsetService
				.getOrInit(config.getSchema(), config.getTable())
				.flatMap(offset -> {
					offset.setActive(true);
					return offsetService.restart(
									config.getSchema(), config.getTable())
							.thenReturn(offset);
				})
				.publishOn(Schedulers.boundedElastic()) // 🔥 Spark ici
				.doOnNext(offset -> {
					try {
						StreamingQuery query =
								SparkIngestionJob.start(
										config,
										topic,
										offset,
										offsetService,
										dataSourceConfig,
										kafkaConfig
								);
						runningJobs.put(jobId, query);
					} catch (Exception e) {
						throw new RuntimeException(
								"Failed to start Spark job for " + jobId, e);
					}
				})
				.then();
	}

	public synchronized Mono<Void> stop(String schema, String table) {
		String jobId = schema + "." + table;

		return Mono.fromRunnable(() -> {
					StreamingQuery query = runningJobs.remove(jobId);
					if (query != null) {
						try {
							query.stop();
						} catch (Exception e) {
							System.out.println(
									"Error stopping Spark job " + jobId);
						}
					}
				})
				.subscribeOn(Schedulers.boundedElastic())
				.then(offsetService.stop(schema, table));
	}

	public boolean isRunning(String schema, String table) {
		return runningJobs.containsKey(schema + "." + table);
	}
}
