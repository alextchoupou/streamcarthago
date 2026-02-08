package group.ventis.streamcarthago;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.hibernate.autoconfigure.HibernateJpaAutoConfiguration;
import org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration;

@SpringBootApplication(
		exclude = {
				DataSourceAutoConfiguration.class,
				HibernateJpaAutoConfiguration.class
		}
)
public class StreamcarthagoApplication {

	public static void main(String[] args) {
		if (System.getProperty("os.name").toLowerCase().contains("win")) {
			System.setProperty("hadoop.home.dir", "C:\\hadoop");
		}
		SpringApplication.run(StreamcarthagoApplication.class, args);
	}
}