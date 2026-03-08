package group.ventis.streamcarthago.controller;

import com.fasterxml.jackson.core.JsonProcessingException;
import group.ventis.streamcarthago.exception.TableNotIngestedException;
import group.ventis.streamcarthago.model.TableConfig;
import group.ventis.streamcarthago.service.IngestionService;
import group.ventis.streamcarthago.service.PollingSchedulerService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Mono;

import java.util.Map;

@RestController
@RequestMapping("api/ingestion")
@RequiredArgsConstructor
@Slf4j
public class IngestionController {

	private final IngestionService ingestionService;
	private final PollingSchedulerService pollingService;

	@PostMapping("/start")
	public Mono<ResponseEntity<Map<String, String>>> start(@RequestBody TableConfig config) throws JsonProcessingException {
		log.info("Received request to start ingestion: {}", config);

		return ingestionService
				.startIngestion(config)
				.map(v -> {
					log.info("Streaming started successfully for table: {}", config.getTable());
					return ResponseEntity.ok(Map.of(
							"status", "success",
							"message", "Streaming started for table: " + config.getTable()
					));
				})
				.onErrorResume(ex -> {
					log.error("Failed to start streaming for table {}: {}", config.getTable(), ex.getMessage(), ex);
					return Mono.just(ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
							.body(Map.of(
									"status", "error",
									"message", "Failed to start streaming: " + ex.getMessage()
							)));
				});
	}

	@PostMapping("/stop")
	public Mono<ResponseEntity<Map<String, String>>> stop(@RequestBody TableConfig config) {
		log.info("Received request to stop ingestion: {}", config);

		return ingestionService
				.stopIngestion(config.getSchema(), config.getTable())
				.then(
					Mono.just(ResponseEntity.ok(
							Map.of( "status", "success",
									"message", "Streaming stopped for table: " + config.getTable()
							)
					))
				)
				.onErrorResume(TableNotIngestedException.class, ex ->
						Mono.just(ResponseEntity.status(HttpStatus.NOT_FOUND)
								.body(Map.of(
										"status", "error",
										"message", ex.getMessage())
								)
						)
				)
				.onErrorResume(ex ->
					 Mono.just(ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
							.body(Map.of(
									"status", "error",
									"message", "Failed to stop streaming: " + ex.getMessage())
							)
					 )
				);
	}

	@PostMapping("/status")
	public Mono<ResponseEntity<Map<String, String>>> status(@RequestBody TableConfig config) {
		log.info("Received request for ingestion status: {}", config);

		boolean running = pollingService.isRunning(config.getSchema(), config.getTable());
		log.info("Status for table {}: {}", config.getTable(), running ? "Running" : "Stopped");

		return Mono.just(ResponseEntity.ok(Map.of(
				"status", "success",
				"tableStatus", running ? "Running" : "Stopped"
		)));
	}

	@PostMapping("/restart")
	public Mono<String> restart(@RequestBody TableConfig config) throws JsonProcessingException {
		return ingestionService
				.restartIngestion(config)
				.thenReturn("Streaming restarted for table: " + config.getTable());
	}
}