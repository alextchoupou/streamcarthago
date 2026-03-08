package group.ventis.streamcarthago.dto;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.AllArgsConstructor;
import lombok.Data;

@Data
@AllArgsConstructor
@Schema(description = "Colonne d'une table")
public class ColumnDto {
	@Schema(description = "Nom de la colonne", example = "id")
	private String name;

	@Schema(description = "Type SQL de la colonne", example = "integer")
	private String type;
}