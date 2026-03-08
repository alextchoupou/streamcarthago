package group.ventis.streamcarthago.controller;

import group.ventis.streamcarthago.dto.QueryRequest;
import group.ventis.streamcarthago.model.QueryDocument;
import group.ventis.streamcarthago.service.QueryBuilderService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("/api/queries")
@RequiredArgsConstructor
@Slf4j
public class QueryController {

	private final QueryBuilderService queryBuilderService;

//	@Operation(summary = "Construire, tester et sauvegarder une requête SQL dynamique")
//	@ApiResponses(value = {
//			@ApiResponse(responseCode = "200", description = "Requête générée et validée",
//					content = @Content(mediaType = "application/json",
//							schema = @Schema(implementation = BuildQueryResponse.class))),
//			@ApiResponse(responseCode = "400", description = "Requête invalide",
//					content = @Content)
//	})
//	@PostMapping(value = "/build", produces = MediaType.APPLICATION_JSON_VALUE)
//	public Mono<BuildQueryResponse> buildQuery(@RequestBody QueryRequest request) {
//		String sql = queryBuilderService.buildSQL(request);
//
//		log.info("\n JSON Reçu : {}, \n Request reçue : {}", request, sql);
//
//		return queryBuilderService.testSQL(sql)
//				.flatMap(valid -> {
//					if (valid) {
//						return queryBuilderService.saveQuery(sql)
//								.then(Mono.just(new BuildQueryResponse(sql, true, "Requête validée et sauvegardée")));
//					} else {
//						return Mono.just(new BuildQueryResponse(sql, false, "SQL invalide"));
//					}
//				})
//				.onErrorResume(ex ->
//						Mono.just(new BuildQueryResponse(sql, false, "Erreur : " + ex.getMessage()))
//				);
//	}

	@Schema(description = "Réponse de la construction de requête")
	public static class BuildQueryResponse {
		private String sql;
		private boolean valid;
		private String message;

		public BuildQueryResponse(String sql, boolean valid, String message) {
			this.sql = sql;
			this.valid = valid;
			this.message = message;
		}

		public String getSql() { return sql; }
		public boolean isValid() { return valid; }
		public String getMessage() { return message; }

		public void setSql(String sql) { this.sql = sql; }
		public void setValid(boolean valid) { this.valid = valid; }
		public void setMessage(String message) { this.message = message; }
	}

	@PostMapping("/build")
	public Mono<QueryDocument> buildQuery(@RequestBody QueryRequest request) {

		String sql = queryBuilderService.buildSQL(request);

		return queryBuilderService.testSQL(sql)
				.flatMap(valid -> {
					if (!valid) {
						return Mono.error(new RuntimeException("SQL invalide"));
					}
					return queryBuilderService.saveQuery(request, sql);
				});
	}

	@PutMapping("/{id}")
	public Mono<QueryDocument> updateQuery(
			@PathVariable String id,
			@RequestBody QueryRequest request) {

		return queryBuilderService.updateQuery(id, request);
	}
}