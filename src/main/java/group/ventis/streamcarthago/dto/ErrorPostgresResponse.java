package group.ventis.streamcarthago.dto;

import lombok.Builder;
import lombok.Data;

import java.time.Instant;

@Data
@Builder
public class ErrorPostgresResponse {
	private String status;
	private String message;
	private String errorCode;
	private Instant timestamp;
}
