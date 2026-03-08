package group.ventis.streamcarthago;

import group.ventis.streamcarthago.dto.QueryRequest;
import group.ventis.streamcarthago.service.QueryBuilderService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class QueryControllerIntegrationTest {

	@Autowired
	private WebTestClient webTestClient;

	// ✅ Remplace @MockBean par @MockitoBean
	@MockitoBean
	private QueryBuilderService queryBuilderService;

	@Test
	void testBuildQueryAPI_singleTable() {

		String mockSQL = "SELECT cashmo.accountnumber_ AS compte, cashmo.amount_ AS montant, " +
				"SUM(cashmo.amount_) OVER (PARTITION BY cashmo.accountingclass_ ORDER BY cashmo.cdate_ " +
				"RANGE BETWEEN INTERVAL '50 days' PRECEDING AND CURRENT ROW) AS total_montant_50j " +
				"FROM cashmo " +
				"WHERE cashmo.amount_ > 100";

		when(queryBuilderService.buildSQL(any(QueryRequest.class))).thenReturn(mockSQL);
		when(queryBuilderService.testSQL(anyString())).thenReturn(Mono.just(true));
		when(queryBuilderService.saveQuery(anyString())).thenReturn(Mono.empty());

		String jsonRequest = """
        {
            "baseTable": {"name": "cashmo"},
            "columns": [
                {"table": "cashmo", "name": "accountnumber_", "alias": "compte"},
                {"table": "cashmo", "name": "amount_", "alias": "montant"}
            ],
            "interval": {"value": 50, "unit": "days"},
            "functions": [
                {
                    "type": "SUM",
                    "table": "cashmo",
                    "column": "amount_",
                    "alias": "total_montant_50j",
                    "partitionBy": [{"table": "cashmo", "column": "accountingclass_"}]
                }
            ],
            "where": {
                "operator": "AND",
                "conditions": [
                    {"table": "cashmo", "column": "amount_", "value": 100, "operator": ">"}
                ]
            }
        }
        """;

		webTestClient.post()
				.uri("/api/queries/build")
				.bodyValue(jsonRequest)
				.exchange()
				.expectStatus().isOk()
				.expectBody()
				.consumeWith(response -> {
					String body = new String(response.getResponseBody());
					System.out.println("Réponse API JSON : " + body);
					assert body.contains("SELECT");
					assert body.contains("SUM(cashmo.amount_)");
				});

		verify(queryBuilderService, times(1)).buildSQL(any(QueryRequest.class));
		verify(queryBuilderService, times(1)).testSQL(anyString());
		verify(queryBuilderService, times(1)).saveQuery(anyString());
	}
}