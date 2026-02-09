package group.ventis.streamcarthago.service;

import group.ventis.streamcarthago.config.TopicNameResolver;
import group.ventis.streamcarthago.model.TableConfig;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;


@Service
@RequiredArgsConstructor
public class IngestionService {

	private final TopicNameResolver topicResolver;
	private final KafkaTopicService kafkaTopicService;
	private final SparkStreamingService sparkStreamingService;


	public Mono<Void> startIngestion(TableConfig tableConfig) {
		String topic = topicResolver.resolve(
				tableConfig.getSchema(), tableConfig.getTable());

		kafkaTopicService.createTopicIfNotExists(topic);

//		offsetService.getOrInit(tableConfig.getSchema(), tableConfig.getTable())
//				.subscribe(
//						offset ->
//						{
//							try {
//								SparkIngestionJob.start(tableConfig, topic, offset, offsetService);
//							} catch (TimeoutException e) {
//								throw new RuntimeException(e);
//							}
//						}
//				);

		return sparkStreamingService.start(tableConfig, topic);
	}

	public Mono<Void> stopIngestion(String schema, String table) {
		return sparkStreamingService.stop(schema, table);
	}
}
