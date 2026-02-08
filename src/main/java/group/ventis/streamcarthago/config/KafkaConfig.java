package group.ventis.streamcarthago.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public record KafkaConfig(
		@Value("${kafka.bootstrap-servers}")
		 String bootstrapServers
) {}
