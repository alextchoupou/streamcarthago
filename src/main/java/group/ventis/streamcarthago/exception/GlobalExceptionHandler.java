package group.ventis.streamcarthago.exception;

import group.ventis.streamcarthago.dto.ErrorPostgresResponse;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;

@RestControllerAdvice
public class GlobalExceptionHandler {

	@ExceptionHandler(IllegalArgumentException.class)
	public ResponseEntity<ErrorPostgresResponse> handleBadRequest(IllegalArgumentException ex) {
		return buildError(
				"BAD_REQUEST",
				ex.getMessage(),
				HttpStatus.BAD_REQUEST
		);
	}

	@ExceptionHandler(TableNotFoundException.class)
	public ResponseEntity<ErrorPostgresResponse> handleTableNotFound(TableNotFoundException ex) {
		return buildError(
				"TABLE_NOT_FOUND",
				ex.getMessage(),
				HttpStatus.NOT_FOUND
		);
	}

	@ExceptionHandler(Exception.class)
	public ResponseEntity<ErrorPostgresResponse> handleGeneric(Exception ex) {
		return buildError(
				"INTERNAL_ERROR",
				"Internal server error",
				HttpStatus.INTERNAL_SERVER_ERROR
		);
	}

	private ResponseEntity<ErrorPostgresResponse> buildError(
			String errorCode,
			String message,
			HttpStatus status
	) {
		ErrorPostgresResponse error = ErrorPostgresResponse.builder()
				.status("ERROR")
				.errorCode(errorCode)
				.message(message)
				.timestamp(Instant.now())
				.build();

		return ResponseEntity.status(status).body(error);
	}
}