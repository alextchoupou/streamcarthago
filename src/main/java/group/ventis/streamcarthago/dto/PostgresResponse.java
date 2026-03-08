package group.ventis.streamcarthago.dto;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.AllArgsConstructor;
import lombok.Data;

@Data
@AllArgsConstructor
@Schema(name = "PostgresResponse")
public class PostgresResponse<T> {

	private String status;   // SUCCESS / ERROR
	private T data;
}
