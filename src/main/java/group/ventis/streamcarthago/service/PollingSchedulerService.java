package group.ventis.streamcarthago.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import group.ventis.streamcarthago.config.TopicNameResolver;
import group.ventis.streamcarthago.model.TableConfig;
import group.ventis.streamcarthago.model.TableStream;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.sql.Timestamp;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;

@Service
@Slf4j
public class PollingSchedulerService {

	@Value("${app.polling.batch-size:1000}")
	private int maxRowsPerPoll;
	private static final Duration POLL_DELAY = Duration.ofSeconds(5);
	@Value("${app.polling.delay-ms:5000}")
	private long pollingDelayMs;
	@Value("${app.kafka.retry:3}")
	private int kafkaRetryAttempts;

	private final TaskScheduler taskScheduler;
	private final JdbcTemplate jdbcTemplate;
	private final OffsetService offsetService;
	private final KafkaTemplate<String, String> kafkaTemplate;
	private final ObjectMapper objectMapper;
	private final TopicNameResolver topicNameResolver;
	private final PinotService pinotService;
	private final PinotSchemaGeneratorService pinotSchemaGeneratorService;

	public PollingSchedulerService(
			@Qualifier("pollingTaskScheduler")TaskScheduler taskScheduler,
			JdbcTemplate jdbcTemplate,
			OffsetService offsetService,
			KafkaTemplate<String, String> kafkaTemplate,
			ObjectMapper objectMapper,
			TopicNameResolver topicNameResolver,
			PinotService pinotService,
			PinotSchemaGeneratorService pinotSchemaGeneratorService
	) {
		this.taskScheduler = taskScheduler;
		this.jdbcTemplate = jdbcTemplate;
		this.offsetService = offsetService;
		this.kafkaTemplate = kafkaTemplate;
		this.objectMapper = objectMapper;
		this.topicNameResolver = topicNameResolver;
		this.pinotService = pinotService;
		this.pinotSchemaGeneratorService = pinotSchemaGeneratorService;
	}

	private final Map<String, ScheduledFuture<?>> runningTasks = new ConcurrentHashMap<>();
	private final Map<String, Map<String, String>> metadataCache = new ConcurrentHashMap<>();


	// =========================================================
	// PUBLIC API
	// =========================================================

	public synchronized Mono<Void> start(TableConfig config, String topic) {

		if (runningTasks.containsKey(topic)) {
			return Mono.error(new IllegalStateException("Polling already running for topic " + topic));
		}

		Map<String, String> columnTypes =
				pinotSchemaGeneratorService.getColumnTypes(
						config.getSchema(),
						config.getTable()
				);

		metadataCache.put(topic, columnTypes);

		schedulePollingTask(config, topic);

		return Mono.empty();

	}

	public synchronized Mono<Void> stop(String schema, String table) {

		String topic = topicNameResolver.resolve(schema, table);
		ScheduledFuture<?> future = runningTasks.remove(topic);

		if (future != null) {
			future.cancel(true);
			log.info("Stopped polling for {}", topic);
		}

		metadataCache.remove(topic);

		return offsetService.stop(schema, table);
	}

	public boolean isRunning(String schema, String table) {
		return runningTasks.containsKey(topicNameResolver.resolve(schema, table));
	}

	// =========================================================
	// SCHEDULING
	// =========================================================

	private void schedulePollingTask(TableConfig config, String topic) {

		Map<String, String> columnTypes = metadataCache.get(topic);

		Runnable task = () -> safePoll(config, topic, columnTypes);

		ScheduledFuture<?> future =
				taskScheduler.scheduleWithFixedDelay(task, POLL_DELAY);

		runningTasks.put(topic, future);

		log.info("Started polling for topic {}", topic);
	}

	private void safePoll(TableConfig config, String topic, Map<String, String> columnTypes) {
		try {
			poll(config, topic, columnTypes);
		} catch (Exception e) {
			log.error("Polling error for topic {}", topic, e);
		}
	}

	// =========================================================
	// CORE POLLING LOGIC
	// =========================================================

	private void poll(TableConfig config, String topic, Map<String, String> columnTypes) {

		TableStream offset = offsetService
				.getOrInit(config.getSchema(), config.getTable())
				.block();

		if (offset == null || !offset.isActive()) {
			return;
		}

		List<Map<String, Object>> rows = fetchRows(config, offset);

		if (rows.isEmpty()) {
			return;
		}

		sendRowsToKafka(rows, topic, columnTypes);
		updateOffset(config, rows);

		log.info("Processed {} rows for {}", rows.size(), config.getTable());
	}

	// =========================================================
	// DATABASE
	// =========================================================

	private List<Map<String, Object>> fetchRows(TableConfig config, TableStream offset) {

		String sql = buildPollingQuery(config);

		Timestamp lastCdateTs = Timestamp.from(offset.getLastCdate());

		return jdbcTemplate.queryForList(
				sql,
				lastCdateTs,
				lastCdateTs,
				offset.getLastPk()
		);
	}

	private String buildPollingQuery(TableConfig config) {

		return """
            SELECT *
            FROM %s.%s
            WHERE cdate_ > ?
               OR (cdate_ = ? AND pk_ > ?)
            ORDER BY cdate_, pk_
            LIMIT %d
        """.formatted(
				config.getSchema(),
				config.getTable(),
				maxRowsPerPoll
		);
	}

	// =========================================================
	// KAFKA
	// =========================================================

	private void sendRowsToKafka(List<Map<String, Object>> rows, String topic, Map<String, String> columnTypes) {

		for (Map<String, Object> row : rows) {

			long pk = ((Number) row.get("pk_")).longValue();
			String json = toJson(row, columnTypes);

			kafkaTemplate.send(topic, Long.toString(pk), json)
					.whenComplete((result, ex) -> {
						if (ex != null) {
							log.error("Failed to send message with key {}", pk, ex);
						}
					});
		}
	}

	private String toJson(Map<String, Object> row, Map<String, String> columnTypes) {
		try {
			ObjectNode node = pinotService.transformRow(row, columnTypes);
			return objectMapper.writeValueAsString(node);
		} catch (Exception e) {
			throw new RuntimeException("JSON serialization failed", e);
		}
	}

	// =========================================================
	// OFFSET MANAGEMENT
	// =========================================================

	private void updateOffset(TableConfig config, List<Map<String, Object>> rows) {

		Map<String, Object> last = rows.get(rows.size() - 1);

		offsetService.updateOffset(
				config.getSchema(),
				config.getTable(),
				((Timestamp) last.get("cdate_")).toInstant(),
				((Number) last.get("pk_")).longValue()
		).block();
	}
}