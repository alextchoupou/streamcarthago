package group.ventis.streamcarthago.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import java.time.Instant;

@Document(collection = "table_streams")
@Data
@AllArgsConstructor
@NoArgsConstructor
public class TableStream {
	@Id
	private String id; // schema.table

	private String schema;
	private String table;

	private Instant lastCdate;
	private Long lastPk;

	private boolean active;

	private Instant updatedAt;
	private Instant createdAt;
}
