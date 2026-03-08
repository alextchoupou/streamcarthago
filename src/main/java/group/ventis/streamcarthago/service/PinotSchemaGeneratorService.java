package group.ventis.streamcarthago.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Service
@RequiredArgsConstructor
@Slf4j
public class PinotSchemaGeneratorService {

	private final JdbcTemplate jdbcTemplate;
	private final ObjectMapper objectMapper;

	public ObjectNode generateSchema(String schema, String table) {

		List<Map<String, Object>> columns =
				jdbcTemplate.queryForList("""
                        SELECT column_name, data_type
                        FROM information_schema.columns
                        WHERE table_schema = ?
                        AND table_name = ?
                        """, schema, table);

		ObjectNode root = objectMapper.createObjectNode();
		root.put("schemaName", schema + "_" + table);
		root.put("enableColumnBasedNullHandling", true);

		ArrayNode dimensions = objectMapper.createArrayNode();
		ArrayNode metrics = objectMapper.createArrayNode();
		ArrayNode dateTimes = objectMapper.createArrayNode();

		for (Map<String, Object> col : columns) {

			String name = (String) col.get("column_name");
			String type = (String) col.get("data_type");

			if (type.toLowerCase().contains("timestamp") || type.toLowerCase().contains("date")) {

				ObjectNode dt = objectMapper.createObjectNode();
				dt.put("name", name);
				dt.put("dataType", "LONG");
				dt.put("format", "1:MILLISECONDS:EPOCH");
				dt.put("granularity", "1:MILLISECONDS");
				dateTimes.add(dt);

			} else if (type.contains("numeric")
					|| type.contains("bigint")
					|| type.contains("integer")
					|| type.contains("double")) {

				ObjectNode metric = objectMapper.createObjectNode();
				metric.put("name", name);
				metric.put("dataType", "DOUBLE");
				metric.put("defaultNullValue", 0.0);
				metrics.add(metric);

			} else if (type.contains("boolean")) {

				ObjectNode dim = objectMapper.createObjectNode();
				dim.put("name", name);
				dim.put("dataType", "BOOLEAN");
				dim.put("defaultNullValue", false);
				dimensions.add(dim);

			} else {

				ObjectNode dim = objectMapper.createObjectNode();
				dim.put("name", name);
				dim.put("dataType", "STRING");
				dim.put("defaultNullValue", "");
				dimensions.add(dim);
			}
		}

		root.set("dimensionFieldSpecs", dimensions);
		root.set("metricFieldSpecs", metrics);
		root.set("dateTimeFieldSpecs", dateTimes);

		return root;
	}

	public Map<String, String> getColumnTypes(String schema, String table) {

		String sql = """
        SELECT column_name, data_type
        FROM information_schema.columns
        WHERE table_schema = ?
        AND table_name = ?
        """;

		return jdbcTemplate.query(sql,
				rs -> {
					Map<String, String> map = new HashMap<>();
					while (rs.next()) {
						map.put(
								rs.getString("column_name"),
								rs.getString("data_type")
						);
					}
					return map;
				},
				schema, table
		);
	}

}

