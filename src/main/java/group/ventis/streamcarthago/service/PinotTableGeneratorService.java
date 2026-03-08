package group.ventis.streamcarthago.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import group.ventis.streamcarthago.config.PinotProperties;
import group.ventis.streamcarthago.config.TopicNameResolver;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class PinotTableGeneratorService {

	private final ObjectMapper objectMapper;
	private final TopicNameResolver topicResolver;
	private final PinotProperties pinotProperties;

	public ObjectNode generateTableConfig(String schema, String table) {

		String topic = topicResolver.resolve(schema, table);

		ObjectNode root = objectMapper.createObjectNode();

		root.put("tableName", schema + "_" + table + "_REALTIME");
		root.put("tableType", "REALTIME");

		ObjectNode segmentsConfig = objectMapper.createObjectNode();
		segmentsConfig.put("timeColumnName", "cdate_");
		segmentsConfig.put("timeType", "MILLISECONDS");
		segmentsConfig.put("schemaName", schema + "_" + table);
		segmentsConfig.put("replicasPerPartition", pinotProperties.replication());
		root.set("segmentsConfig", segmentsConfig);

		root.set("tenants", objectMapper.createObjectNode());

		ObjectNode tableIndexConfig = objectMapper.createObjectNode();
		tableIndexConfig.put("nullHandlingEnabled", true);
		tableIndexConfig.put("loadMode", "MMAP");


		ObjectNode streamConfig = objectMapper.createObjectNode();
		streamConfig.put("streamType", "kafka");
		streamConfig.put("stream.kafka.topic.name", topic);
		//streamConfig.put("stream.kafka.consumer.type", "highlevel");
		streamConfig.put("stream.kafka.consumer.factory.class.name",
				"org.apache.pinot.plugin.stream.kafka20.KafkaConsumerFactory");
		streamConfig.put("stream.kafka.decoder.class.name",
				"org.apache.pinot.plugin.inputformat.json.JSONMessageDecoder");
		streamConfig.put("stream.kafka.broker.list", pinotProperties.kafkaBroker());
		streamConfig.put("realtime.segment.flush.threshold.rows", "0");
		streamConfig.put("realtime.segment.flush.autotune.initialRows", "3000000");
		streamConfig.put("realtime.segment.flush.threshold.time", "24h");
		streamConfig.put("realtime.segment.flush.threshold.segment.size", "500M");
		streamConfig.put("stream.kafka.consumer.prop.auto.offset.reset", "smallest");

		tableIndexConfig.set("streamConfigs", streamConfig);
		root.set("tableIndexConfig", tableIndexConfig);

		ObjectNode metadata = objectMapper.createObjectNode();
		metadata.set("customConfigs", objectMapper.createObjectNode());
		root.set("metadata", metadata);

		return root;
	}
}