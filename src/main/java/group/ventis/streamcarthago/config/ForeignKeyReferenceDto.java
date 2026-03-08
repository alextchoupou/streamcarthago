package group.ventis.streamcarthago.config;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.AllArgsConstructor;
import lombok.Data;

@Data
@AllArgsConstructor
@Schema(description = "Relation de clé étrangère d'une table")
public class ForeignKeyReferenceDto {

	@Schema(description = "Colonne locale (clé étrangère)", example = "categorypk_")
	private String localColumn;

	@Schema(description = "Table référencée", example = "clientcategory")
	private String referencedTable;

	@Schema(description = "Colonne référencée (clé primaire)", example = "pk_")
	private String referencedColumn;
}
