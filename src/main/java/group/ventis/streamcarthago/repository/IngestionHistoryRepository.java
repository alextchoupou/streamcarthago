package group.ventis.streamcarthago.repository;

import group.ventis.streamcarthago.model.IngestionHistory;
import org.springframework.data.mongodb.repository.ReactiveMongoRepository;
import reactor.core.publisher.Flux;

public interface IngestionHistoryRepository extends ReactiveMongoRepository<IngestionHistory,String> {
	Flux<IngestionHistory> findBySchemaAndTableOrderByCreatedAtDesc(String schema, String table);
}
