package group.ventis.streamcarthago.controller;

import group.ventis.streamcarthago.config.ForeignKeyReferenceDto;
import group.ventis.streamcarthago.dto.ColumnDto;
import group.ventis.streamcarthago.dto.PostgresResponse;
import group.ventis.streamcarthago.dto.ErrorPostgresResponse;
import group.ventis.streamcarthago.dto.ColumnMetadata;
import group.ventis.streamcarthago.exception.TableNotFoundException;
import group.ventis.streamcarthago.service.PostgresService;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.ArraySchema;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;

import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Mono;

import java.util.List;

@RestController
@RequestMapping("/api/metadata")
@RequiredArgsConstructor
@Tag(
		name = "PostgreSQL Metadata API",
		description = "Endpoints for exploring schemas, tables and columns"
)
public class PostgresController {

	private final PostgresService postgresService;

	@Operation(
			summary = "List schemas",
			description = "Returns all non-system PostgreSQL schemas"
	)
	@ApiResponse(
			responseCode = "200",
			description = "Schemas retrieved successfully"
	)
	@ApiResponse(
			responseCode = "500",
			description = "Internal server error",
			content = @Content(schema = @Schema(implementation = ErrorPostgresResponse.class))
	)
	@GetMapping("/schemas")
	public Mono<PostgresResponse<List<String>>> getSchemas() {
		return Mono.fromSupplier(() ->
				new PostgresResponse<>(
						"SUCCESS",
						postgresService.getSchemas()
				)
		);
	}

	@Operation(
			summary = "List tables of a schema"
	)
	@ApiResponse(responseCode = "200", description = "Tables retrieved successfully")
	@ApiResponse(
			responseCode = "400",
			description = "Invalid schema",
			content = @Content(schema = @Schema(implementation = ErrorPostgresResponse.class))
	)
	@GetMapping("/{schema}/tables")
	public Mono<PostgresResponse<List<String>>> getTables(
			@Parameter(description = "Schema name", example = "public")
			@PathVariable String schema) {

		return Mono.fromSupplier(() ->
				new PostgresResponse<>(
						"SUCCESS",
						postgresService.getTables(schema)
				)
		);
	}

	@Operation(
			summary = "List columns of a table"
	)
	@ApiResponse(responseCode = "200", description = "Columns retrieved successfully")
	@ApiResponse(
			responseCode = "400",
			description = "Invalid schema or table",
			content = @Content(schema = @Schema(implementation = ErrorPostgresResponse.class))
	)
	@GetMapping("/{schema}/{table}/columns")
	public Mono<PostgresResponse<List<ColumnMetadata>>> getColumns(
			@Parameter(description = "Schema name", example = "public")
			@PathVariable String schema,

			@Parameter(description = "Table name", example = "transactions")
			@PathVariable String table) {

		return Mono.fromSupplier(() ->
				new PostgresResponse<>(
						"SUCCESS",
						postgresService.getColumns(schema, table)
				)
		);
	}

	@Operation(
			summary = "Récupère les colonnes d'une table et le type SQL de chaque colonne",
			description = "Retourne la liste des colonnes d'une table avec leur nom et type SQL",
			responses = {
					@ApiResponse(
							responseCode = "200",
							description = "Liste des colonnes",
							content = @io.swagger.v3.oas.annotations.media.Content(
									array = @ArraySchema(schema = @io.swagger.v3.oas.annotations.media.Schema(implementation = ColumnDto.class))
							)
					),
					@ApiResponse(responseCode = "404", description = "Table non trouvée")
			}
	)
	@GetMapping("/type/{schema}/{table}/columns")
	public List<ColumnDto> getColumnsWithType(
			@PathVariable String schema,
			@PathVariable String table
	) {
		return postgresService.getColumnsWithType(schema, table);
	}

	@Operation(summary = "Récupère toutes les clés étrangères d'une table",
			description = "Pour une table donnée, renvoie toutes les colonnes qui sont des clés étrangères, avec la table et la colonne référencée.")
	@ApiResponses(value = {
			@ApiResponse(responseCode = "200", description = "Liste des clés étrangères trouvées"),
			@ApiResponse(responseCode = "404", description = "Table non trouvée"),
			@ApiResponse(responseCode = "500", description = "Erreur interne du serveur")
	})
	@GetMapping("/{schema}/{table}/foreign-keys")
	public List<ForeignKeyReferenceDto> getForeignKeys(
			@PathVariable String schema,
			@PathVariable String table
	) {
		List<ForeignKeyReferenceDto> result = postgresService.getForeignKeys(schema, table);
		if (result.isEmpty()) {
			throw new TableNotFoundException(schema, table);
		}
		return result;
	}
}