package group.ventis.streamcarthago.repository;

import group.ventis.streamcarthago.model.QueryDocument;
import org.springframework.data.mongodb.repository.ReactiveMongoRepository;

public interface  QueryRepository extends ReactiveMongoRepository<QueryDocument, String> {
}
