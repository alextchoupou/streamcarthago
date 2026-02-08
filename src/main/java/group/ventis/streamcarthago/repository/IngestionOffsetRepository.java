package group.ventis.streamcarthago.repository;

import group.ventis.streamcarthago.model.TableStream;
import org.springframework.data.mongodb.repository.ReactiveMongoRepository;

public interface IngestionOffsetRepository extends ReactiveMongoRepository <TableStream, String> {
}
