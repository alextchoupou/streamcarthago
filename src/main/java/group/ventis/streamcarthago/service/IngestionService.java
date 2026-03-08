package group.ventis.streamcarthago.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.node.ObjectNode;
import group.ventis.streamcarthago.config.TopicNameResolver;
import group.ventis.streamcarthago.exception.TableNotIngestedException;
import group.ventis.streamcarthago.model.TableConfig;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;


@Service
@RequiredArgsConstructor
@Slf4j
public class IngestionService {

	private final TopicNameResolver topicResolver;
	private final KafkaTopicService kafkaTopicService;
	private final PollingSchedulerService pollingSchedulerService;
	private final IngestionHistoryService ingestionHistoryService;
	private final OffsetService offsetService;
	private final PinotSchemaGeneratorService pinotSchemaGeneratorService;
	private final PinotAdminService pinotAdminService;
	private final PinotTableGeneratorService pinotTableGeneratorService;

	// =========================================================
	// START INGESTION
	// =========================================================

	public Mono<Void> startIngestion(TableConfig tableConfig) throws JsonProcessingException {

		String schema = tableConfig.getSchema();
		String table = tableConfig.getTable();
		String topic = topicResolver.resolve(schema, table);

		// Créer schema/table Pinot automatiquement
		log.info("Generating Pinot schema for schema='{}' table='{}'", schema, table);
		ObjectNode schemaJson = pinotSchemaGeneratorService.generateSchema(schema, table);
		log.info("Generated schema JSON: {}", schemaJson.toPrettyString());

		ObjectNode tableJson = pinotTableGeneratorService.generateTableConfig(schema, table);

		log.info("Starting ingestion for {}.{} -> topic [{}]", schema, table, topic);

		try {
			kafkaTopicService.createTopicIfNotExists(topic);
		} catch (Exception e) {
			log.error("Topic provisioning failed for [{}]", topic, e);
			return ingestionHistoryService
					.record(schema, table, topic, "START", "ERROR", e.getMessage())
					.then(Mono.error(e));
		}

		return pinotAdminService.createSchemaIfNotExists(schemaJson)
				.doOnError(e -> log.error("Pinot schema creation failed", e))
				.then(pinotAdminService.createTableIfNotExists(tableJson))
				.doOnError(e -> log.error("Pinot table creation failed", e))
				.then(Mono.fromRunnable(() -> kafkaTopicService.createTopicIfNotExists(topic)))
				.then(offsetService.getOrInit(schema, table))
				.flatMap(offsetService::activate)
				.then(pollingSchedulerService.start(tableConfig, topic))
				.then(
						ingestionHistoryService.record(
								schema, table, topic,
								"START",
								"SUCCESS",
								"Ingestion started successfully"
						)
				)
				.doOnSuccess(
						v -> log.info("Ingestion started successfully for {}.{} (topic [{}])", schema, table, topic)
				)
				.doOnError(e ->
						log.error("Failed to start ingestion for {}.{}", schema, table, e)
				)
				.onErrorResume(e ->
						ingestionHistoryService
								.record(schema, table, topic, "START", "ERROR", e.getMessage())
								.then(Mono.error(e))
				).then();
	}

	// =========================================================
	// STOP INGESTION
	// =========================================================

	public Mono<Void> stopIngestion(String schema, String table) {
		String topic = topicResolver.resolve(schema, table);

		log.info("Stopping ingestion for {}.{} (topic [{}])", schema, table, topic);

		return pollingSchedulerService
				.stop(schema, table)
				.then(Mono.defer(() ->
						ingestionHistoryService.record(schema, table, topic, "STOP", "SUCCESS", "Stopped ingestion successfully")
				))
				.onErrorResume(TableNotIngestedException.class, e ->
						ingestionHistoryService.record(schema, table, topic, "STOP", "WARNING", "Ingestion not active, nothing to stop")
				)
				.onErrorResume(e ->
						ingestionHistoryService.record(schema, table, topic, "STOP", "ERROR", e.getMessage())
				)
				.then();
	}

	// =========================================================
	// RESTART INGESTION
	// =========================================================

	public Mono<Void> restartIngestion(TableConfig tableConfig) throws JsonProcessingException {
		String schema = tableConfig.getSchema();
		String table = tableConfig.getTable();
		String topic = topicResolver.resolve(schema, table);

		log.info("Restarting ingestion for {}.{} (topic [{}])", schema, table, topic);

		return stopIngestion(schema, table)
				.onErrorResume(e -> Mono.empty())
				.then(startIngestion(tableConfig))
				.flatMap(v ->
						ingestionHistoryService
								.record(schema, table, topic, "RESTART", "SUCCESS", "Ingestion restarted successfully")
								.then()
				)
				.onErrorResume(e ->
						ingestionHistoryService
								.record(schema, table, topic, "RESTART", "ERROR", e.getMessage())
								.then(Mono.fromRunnable(() -> log.error(
										"Failed to restart ingestion for {}.{}", schema, table, e
								)))
				);
	}
}