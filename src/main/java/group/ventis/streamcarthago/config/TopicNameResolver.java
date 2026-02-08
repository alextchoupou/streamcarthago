package group.ventis.streamcarthago.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class TopicNameResolver {

	@Value("${app.env}")
	private String env;

	@Value("${app.domain}")
	private String domain;

	public String resolve(String schema, String table) {
		return String.format("%s.%s.%s.%s", env, domain, schema, table);
	}
}
