package group.ventis.streamcarthago.dto;

import lombok.AllArgsConstructor;
import lombok.Data;

@Data
@AllArgsConstructor
public class ColumnMetadata {

	private String columnName;
	private String dataType;
	private boolean nullable;
}