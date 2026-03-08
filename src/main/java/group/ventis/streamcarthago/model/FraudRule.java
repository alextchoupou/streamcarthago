package group.ventis.streamcarthago.model;

import lombok.Data;

@Data
public class FraudRule {

	private String function;   // SUM
	private String column;     // amount
	private String operator;   // GT
	private String value;      // 200000
}
