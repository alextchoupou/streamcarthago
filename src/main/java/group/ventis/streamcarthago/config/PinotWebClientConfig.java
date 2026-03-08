package group.ventis.streamcarthago.config;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.web.reactive.function.client.ExchangeFilterFunction;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.netty.http.client.HttpClient;

import java.time.Duration;


@Configuration
@RequiredArgsConstructor
@Slf4j
public class PinotWebClientConfig {

	private final PinotProperties properties;

	@Bean
	public WebClient pinotControllerWebClient() {

		HttpClient httpClient = HttpClient.create()
				.responseTimeout(Duration.ofMillis(properties.timeout()));

		return WebClient.builder()
				.baseUrl(properties.url())
				.clientConnector(new ReactorClientHttpConnector(httpClient))
				.filter(logRequest())
				.filter(logResponse())
				.build();
	}

	private ExchangeFilterFunction logRequest() {
		return ExchangeFilterFunction.ofRequestProcessor(request -> {
			log.info(" PINOT REQUEST: {} {}", request.method(), request.url());
			return reactor.core.publisher.Mono.just(request);
		});
	}

	private ExchangeFilterFunction logResponse() {
		return ExchangeFilterFunction.ofResponseProcessor(response -> {
			log.info(" PINOT RESPONSE: {}", response.statusCode());
			return reactor.core.publisher.Mono.just(response);
		});
	}
}