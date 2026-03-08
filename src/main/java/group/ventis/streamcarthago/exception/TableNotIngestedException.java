package group.ventis.streamcarthago.exception;

public class TableNotIngestedException extends RuntimeException{
	public TableNotIngestedException(String id) {
		super("Table ingestion has not started yet for Topic: " + id);
	}
}