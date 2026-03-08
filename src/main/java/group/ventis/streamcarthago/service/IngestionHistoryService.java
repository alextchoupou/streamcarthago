package group.ventis.streamcarthago.service;

import group.ventis.streamcarthago.repository.IngestionHistoryRepository;
import group.ventis.streamcarthago.model.IngestionHistory;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;

@Service
@Slf4j
@RequiredArgsConstructor
public class IngestionHistoryService {

	private final IngestionHistoryRepository repository;

	public Mono<IngestionHistory> record(String schema, String table, String topic,
	                                             String action, String status, String message) {
		IngestionHistory ingestionHistory = IngestionHistory.builder()
				.schema(schema)
				.table(table)
				.topic(topic)
				.action(action)
				.status(status)
				.message(message)
				.createdAt(Instant.now())
				.build();
		return repository.save(ingestionHistory);
	}

	public Flux<IngestionHistory> getHistory(String schema, String table) {
		return repository.findBySchemaAndTableOrderByCreatedAtDesc(schema, table);
	}
}