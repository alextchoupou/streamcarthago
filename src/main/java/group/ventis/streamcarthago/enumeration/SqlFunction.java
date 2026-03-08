package group.ventis.streamcarthago.enumeration;

public enum SqlFunction {

	SUM("SUM(%s)"),
	COUNT("COUNT(*)"),
	AVG("AVG(%s)"),
	MIN("MIN(%s)"),
	MAX("MAX(%s)"),
	VALUE("%s");

	private final String template;

	SqlFunction(String template) {
		this.template = template;
	}

	public String apply(String column) {
		return template.formatted(column);
	}
}
