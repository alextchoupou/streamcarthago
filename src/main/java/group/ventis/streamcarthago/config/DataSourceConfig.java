package group.ventis.streamcarthago.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public record DataSourceConfig(
		@Value("${source.db.url}") String url,
		@Value("${source.db.user}") String user,
		@Value("${source.db.password}") String password
) {
}
