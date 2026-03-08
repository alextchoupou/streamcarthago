package group.ventis.streamcarthago.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import java.time.Instant;

@Document(collection = "ingestion_history")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class IngestionHistory {
	@Id
	private String id;
	private String schema;
	private String table;
	private String topic;
	private String action;
	private String status;
	private String message;
	private Instant createdAt;
}