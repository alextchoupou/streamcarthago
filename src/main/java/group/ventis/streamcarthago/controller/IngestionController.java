package group.ventis.streamcarthago.controller;

import group.ventis.streamcarthago.model.TableConfig;
import group.ventis.streamcarthago.service.IngestionService;
import group.ventis.streamcarthago.service.SparkStreamingService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("api/ingestion")
@RequiredArgsConstructor
public class IngestionController {
	private final IngestionService ingestionService;
	private final SparkStreamingService sparkStreamingService;

	@PostMapping("/start")
	public Mono<String> start(@RequestBody TableConfig config) {
		return ingestionService
				.startIngestion(config)
				.thenReturn(
						"Streaming started for table: " + config.getTable());
	}

	@PostMapping("/stop")
	public Mono<String> stop(@RequestBody TableConfig config) {
		return ingestionService
				.stopIngestion(config.getSchema(), config.getTable())
				.thenReturn(
						"Streaming stopped for table: " + config.getTable());
	}

	@PostMapping("/status")
	public Mono<String> status(@RequestBody TableConfig config) {
		return Mono.just(
				sparkStreamingService.isRunning(
						config.getSchema(), config.getTable())
						? "Running"
						: "Stopped"
		);
	}

}
