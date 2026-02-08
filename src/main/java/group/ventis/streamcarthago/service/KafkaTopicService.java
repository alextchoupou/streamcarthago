package group.ventis.streamcarthago.service;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
@RequiredArgsConstructor
public class KafkaTopicService {

	private final AdminClient adminClient;

	public void createTopicIfNotExists(String topic) {
		try {
			if (adminClient.listTopics().names().get().contains(topic)) {
				return;
			}

			NewTopic newTopic = new NewTopic(topic, 6, (short) 3);
			adminClient.createTopics(List.of(newTopic)).all().get();
		} catch (Exception e) {
			throw new RuntimeException("Kafka topic creation failed", e);
		}
	}
}
