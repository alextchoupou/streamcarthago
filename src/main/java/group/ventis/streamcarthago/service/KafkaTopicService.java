package group.ventis.streamcarthago.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Set;

@Service
@RequiredArgsConstructor
@Slf4j
public class KafkaTopicService {

	private final AdminClient adminClient;

	@Value("${app.kafka.topic.partitions:6}")
	private int partitions;

	@Value("${app.kafka.topic.replication-factor:3}")
	private short replicationFactor;

	// =========================================================
	// CREATE TOPIC IF NOT EXISTS
	// =========================================================

	public void createTopicIfNotExists(String topic) {

		try {
			log.debug("Checking existence of Kafka topic [{}]", topic);

			Set<String> existingTopics =
					adminClient.listTopics().names().get();

			if (existingTopics.contains(topic)) {
				log.debug("Kafka topic [{}] already exists", topic);
				return;
			}

			log.info("Creating Kafka topic [{}] with partitions={} replicationFactor={}",
					topic, partitions, replicationFactor);

			NewTopic newTopic =
					new NewTopic(topic, partitions, replicationFactor);

			adminClient.createTopics(List.of(newTopic))
					.all()
					.get();

			log.info("Kafka topic [{}] successfully created", topic);

		} catch (Exception e) {

			log.error("Failed to create Kafka topic [{}]", topic, e);

			throw new IllegalStateException(
					"Kafka topic creation failed for topic " + topic, e
			);
		}
	}
}