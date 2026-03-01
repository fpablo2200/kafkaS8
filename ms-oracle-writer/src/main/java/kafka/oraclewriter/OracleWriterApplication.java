package kafka.oraclewriter;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class OracleWriterApplication {

    public static void main(String[] args) {
        SpringApplication.run(OracleWriterApplication.class, args);
    }
}
