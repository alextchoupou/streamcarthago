package group.ventis.streamcarthago.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.ZoneOffset;
import java.util.Map;

@Service
@RequiredArgsConstructor
@Slf4j
public class PinotService {

	private final ObjectMapper objectMapper;


	/**
	 * Transforme une ligne PostgreSQL en JSON compatible Pinot
	 * - Dates/timestamps  -> epoch ms (LONG)
	 * - Nulls             -> null (pas de valeurs sentinelles)
	 * - BIGINT/INT        -> long
	 * - NUMERIC/DOUBLE    -> double
	 * - BOOLEAN           -> boolean
	 * - TEXT/VARCHAR      -> string
	 */

	public ObjectNode transformRow(Map<String, Object> row,
	                               Map<String, String> columnTypes) {

		ObjectNode node = objectMapper.createObjectNode();

		for (Map.Entry<String, Object> entry : row.entrySet()) {

			String key = entry.getKey();
			Object value = entry.getValue();
			String pgType = columnTypes.get(key).toLowerCase();

			if (value == null) {
				node.putNull(key);
				continue;
			}
			if (value instanceof Timestamp ts) {
				node.put(key, ts.toInstant().toEpochMilli());
				continue;
			}
			if (value instanceof java.sql.Date d) {
				long epochMillis = d.toLocalDate()
						.atStartOfDay(ZoneOffset.UTC)
						.toInstant()
						.toEpochMilli();
				node.put(key, epochMillis);
				continue;
			}
			if (value instanceof Boolean b) {
				node.put(key, b);
				continue;
			}
			if (value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long) {
				node.put(key, ((Number) value).longValue());
				continue;
			}
			if (value instanceof Double || value instanceof Float) {
				node.put(key, ((Number) value).doubleValue());
				continue;
			}
			if (value instanceof BigDecimal bd) {
				node.put(key, bd.doubleValue());
				continue;
			}
			node.put(key, value.toString());
		}
		return node;
	}

	/**
	 * Génère le schema Pinot dynamiquement (dimension, metric, date)
	 */
//	public ObjectNode generatePinotSchema(String schema, String table, List<Map<String, Object>> sampleRows) {
//		ObjectNode root = objectMapper.createObjectNode();
//		root.put("schemaName", schema + "." + table);
//
//		ArrayNode dimensions = objectMapper.createArrayNode();
//		ArrayNode metrics = objectMapper.createArrayNode();
//		ArrayNode dateTimes = objectMapper.createArrayNode();
//
//		Map<String, Object> sample = sampleRows.isEmpty() ? Map.of() : sampleRows.get(0);
//
//		for (String col : sample.keySet()) {
//			Object value = sample.get(col);
//
//			if (col.endsWith("cdate_") || col.endsWith("udate_") || col.endsWith("date")) {
//				ObjectNode dt = objectMapper.createObjectNode();
//				dt.put("name", col);
//				dt.put("dataType", "TIMESTAMP");
//				dt.put("format", "1:MILLISECONDS:EPOCH");
//				dt.put("granularity", "1:MILLISECONDS");
//				dateTimes.add(dt);
//
//			} else if (col.endsWith("pk_") || value instanceof Number) {
//				ObjectNode metric = objectMapper.createObjectNode();
//				metric.put("name", col);
//				metric.put("dataType", "DOUBLE");
//				metric.put("defaultNullValue", 0.0);
//				metrics.add(metric);
//
//			} else if (value instanceof Boolean) {
//				ObjectNode dim = objectMapper.createObjectNode();
//				dim.put("name", col);
//				dim.put("dataType", "BOOLEAN");
//				dim.put("defaultNullValue", false);
//				dimensions.add(dim);
//
//			} else {
//				ObjectNode dim = objectMapper.createObjectNode();
//				dim.put("name", col);
//				dim.put("dataType", "STRING");
//				dim.put("defaultNullValue", "");
//				dimensions.add(dim);
//			}
//		}
//
//		root.set("dimensionFieldSpecs", dimensions);
//		root.set("metricFieldSpecs", metrics);
//		root.set("dateTimeFieldSpecs", dateTimes);
//
//		return root;
//	}
}

