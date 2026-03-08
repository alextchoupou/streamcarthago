package group.ventis.streamcarthago.model;

import group.ventis.streamcarthago.dto.QueryRequest;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

@Document(collection = "queries")
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class QueryDocument {

	@Id
	private String id;

	private String sql;

	private QueryRequest request;

	private boolean valid;

	private int version;

	@Builder.Default
	private List<QueryHistory> history = new ArrayList<>();

	private LocalDateTime createdAt;

	private LocalDateTime updatedAt;
}
