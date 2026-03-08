package group.ventis.streamcarthago.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import group.ventis.streamcarthago.config.PinotProperties;
import jakarta.ws.rs.core.MediaType;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

@Service
@RequiredArgsConstructor
@Slf4j
public class PinotAdminService {

	private final WebClient webClient;
	private final PinotProperties pinotProperties;
	private final ObjectMapper objectMapper;


	public Mono<Void> createSchemaIfNotExists(ObjectNode schemaJson) throws JsonProcessingException {

		return webClient.post()
				.uri(pinotProperties.url() + "/schemas")
				.header(MediaType.APPLICATION_JSON)
				.bodyValue(objectMapper.writeValueAsString(schemaJson))
				.exchangeToMono(response -> {
					if (response.statusCode().isError()) {
						return response.bodyToMono(String.class)
								.map(body -> {
									System.out.println("Pinot error body: " + body);
									log.error("Failed to create schema: HTTP {} - {}", response.statusCode(), body);
									return body;
								});
					}
					return response.bodyToMono(String.class);
				})
				.then();
	}


	public Mono<Void> createTableIfNotExists(ObjectNode tableJson) throws JsonProcessingException {

		log.info("Schema JSON to send: {}", tableJson.toPrettyString());

		return webClient.post()
				.uri(pinotProperties.url() + "/tables")
				.header(MediaType.APPLICATION_JSON)
				.bodyValue(objectMapper.writeValueAsString(tableJson))
				.exchangeToMono(response -> {
					if (response.statusCode().isError()) {
						return response.bodyToMono(String.class)
								.flatMap(body -> {
									log.error("Pinot Table Error: {} - {}", response.statusCode(), body);
									return Mono.error(new RuntimeException("Pinot error: " + body));
								});
					}
					return response.releaseBody();
				});
	}
}