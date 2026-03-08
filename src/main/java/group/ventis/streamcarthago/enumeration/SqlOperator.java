package group.ventis.streamcarthago.enumeration;

public enum SqlOperator {

	EQ("="),
	NE("<>"),
	GT(">"),
	GTE(">="),
	LT("<"),
	LTE("<="),
	STARTS_WITH("LIKE"),
	CONTAINS("LIKE"),
	ENDS_WITH("LIKE");

	private final String sql;

	SqlOperator(String sql) {
		this.sql = sql;
	}

	public String getSql() {
		return sql;
	}
}
