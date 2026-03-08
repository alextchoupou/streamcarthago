package group.ventis.streamcarthago.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;


@Component
public record PinotProperties(

		@Value("${pinot.controller.url}") String url,
		@Value("${pinot.replication:1}") String replication,
		@Value("${pinot.kafka.broker}") String kafkaBroker,
		@Value("${pinot.controller.timeout:5000}") long timeout

) {}
