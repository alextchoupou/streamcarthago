package group.ventis.streamcarthago.model;

import group.ventis.streamcarthago.dto.QueryRequest;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class QueryHistory {

	private int version;
	private String sql;
	private QueryRequest request;
	private LocalDateTime modifiedAt;
}