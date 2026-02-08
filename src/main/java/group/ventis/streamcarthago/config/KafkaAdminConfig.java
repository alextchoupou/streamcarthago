package group.ventis.streamcarthago.config;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaAdmin;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaAdminConfig {

	/*
	@Bean
	public AdminClient adminClient(
			@Value("${kafka.bootstrap-servers}") String bootstrapServers) {

		Properties props = new Properties();
		props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

		return AdminClient.create(props);
	}
	 */
	@Bean
	public KafkaAdmin kafkaAdmin(
			@Value("${kafka.bootstrap-servers}") String servers) {

		Map<String, Object> configs = new HashMap<>();
		configs.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, servers);
		return new KafkaAdmin(configs);
	}

	@Bean
	public AdminClient adminClient(KafkaAdmin kafkaAdmin) {
		return AdminClient.create(kafkaAdmin.getConfigurationProperties());
	}

}
