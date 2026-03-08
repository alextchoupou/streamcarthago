package group.ventis.streamcarthago.exception;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.ResponseStatus;

@ResponseStatus(HttpStatus.NOT_FOUND)
public class TableNotFoundException extends RuntimeException {
	public TableNotFoundException(String schema, String table) {
		super("Table not found: " + schema + "." + table);
	}
}
